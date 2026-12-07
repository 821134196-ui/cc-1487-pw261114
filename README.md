# 普通文件上的双条带映射与布局迁移：冻结单条带 vs 短暂双写

一个纯 Python 标准库实现的存储迁移原型：在**普通文件**之上实现两套条带映射，
在布局迁移期间持续支持小范围覆盖；保证**搬了一半的条带绝不被读**，并把迁移窗口内
写进旧条带的修改通过**复制日志**可控、幂等地归入新版；结合读路由、复制日志与
原位置回收，提供两条可比较的迁移路径（**冻结单条带** 与 **短暂双写**）。

验证体系会注入**真实进程退出**（子进程 `os._exit(137)`）、**目标短写**（强制
`pwrite` 短写）以及恢复后的**种子随机读**，并核对恢复前后每个逻辑地址的路由
与 CRC32 / SHA-256 内容校验值。

## 一键运行

```bash
# 1) 22 个 unittest（映射/日志/IO 故障/两条路径/崩溃恢复/子进程 E2E）
# 2) 20 个端到端故障注入用例（每个用例都是独立子进程流水线）
./run_checks.sh

# 或只跑矩阵：
python3 run_verification.py matrix
python3 run_verification.py matrix --only dualwrite-halfcopy   # 只跑一个关键用例
```

产物：

- `verification-report.md` / `verification-report.json` —— 20 个用例的逐条结果、
  映射迁移表、CRC/SHA 核对、随机读明细；
- 每个用例的完整现场保留在 `/tmp/smig-matrix-root-*/case-<name>-*/`
  （`meta/state.json`、`layout-v1/`、`layout-v2/`、`replog/`、`workload/applied.log`、
  `snapshots/before.json|recovered.json|verify-report.json`）。

仅依赖 Python ≥ 3.10 标准库，无需安装任何包。

## 两套条带映射

逻辑卷是 `blocks * 4096` 字节的字节数组，默认 64 个逻辑块 = 8 个条带组
（每组 `GROUP_BLOCKS = 8` 块）。两套映射描述同一逻辑地址空间，迁移单位都是
条带组 `g = lba // 8`。

**布局 v1（旧映射，`stripe_migration/mappings.py:MappingV1`）**——每个条带一个
普通文件，组内块连续存放：

```
layout-v1/stripe-<g:04d>.dat
  LBA = g*8 + u  ->  文件内偏移 u*4096
```

**布局 v2（新映射，`MappingV2`）**——同一条带组按 4 列交错到 4 个列文件，
每列每组放 2 块：

```
layout-v2/col-<col>.dat
  u     = lba % 8
  col   = u // 2
  incol = u % 2
  偏移   = (g*2 + incol) * 4096
```

约束 `V2_COLUMNS * V2_BLOCKS_PER_COL == GROUP_BLOCKS` 在建几何时强制校验；
测试验证全部 64 个 LBA 在两套映射下的物理区间各自唯一、无重叠。

## 每带状态机与核心不变量

元数据 `meta/state.json` 是读路由的唯一依据，每次状态迁移都通过
**临时文件 + `os.replace` + 目录 fsync** 原子落盘（`metastore.py`、`iolayer.py`）。

```
                 begin                 copy 中（每块持久化进度）
  v1 ───────────────────────► freeze_copy / dw_copy
  ▲                             │  copy_blocks=k<8：v2 只有 k 块
  │ （崩溃后重开：重做拷贝）      │  读路由仍 = v1（committed=False）
  │                             ▼
  │                    verify_copy（回读 CRC 校验）
  │                             │  dualwrite: enter_merge
  │                             ▼
  │                    merge / drain_replay（按 w0 回放日志）
  │                             │  原子提交：phase=v2, committed=True（同一次 meta 落盘）
  │                             ▼
  └────────────────────────── v2（读路由 = v2）
                                │ reclaim：phase=reclaiming
                                │ unlink layout-v1/stripe-g.dat + 目录 fsync
                                ▼
                          v2 + reclaimed=True（原位置已回收）
```

**不变量 1（半搬不可读）**：`Volume.route_block()` 只看持久化的
`StripeState.committed` 位。`freeze_copy / dw_copy / merge` 期间该位为 False，
所有读都走 v1 旧条带——即使 v2 文件已经写了一半。切换的线性化点是把
`phase=v2` 与 `committed=True` 放进**同一个原子元数据提交**。

**不变量 2（旧条带修改可控归入新版）**：dualwrite 窗口内对未提交条带的写，
`_persist_block()` 先把**完整块镜像**追加到复制日志（带序号、条带号、LBA、
CRC32 帧、fsync），再写旧 v1 条带并 fsync。迁移开始时记录水位线 `w0 = log.tail_seq()`；
批量拷贝完成后，`drain_replay(g)` 在条带锁内按序号回放所有
`stripe=g 且 seq>w0` 的记录到 v2，记录是全块镜像、按序覆盖，因此**幂等**
（拷贝时已包含的块被重复回放也无害）；提交时记录 `w1`。

日志帧格式（`replog.py`）：`RLG1 | ver | seq(u64) | stripe(u32) | lba(u32) |
dlen(u32) | payload | crc32(u32)`。扫描遇 CRC 错/截断尾帧即停止，
恢复时 `truncate_torn_tail()` 截断残尾后继续追加。

**不变量 3（原位置回收在切换 durable 之后）**：提交后才 `unlink` 旧条带文件并
fsync 目录；若在 unlink 与 `reclaimed=True` 落盘之间退出，恢复时以
`FileNotFoundError` 幂等重试。`space_report()` 统计 v1/v2 实际占用与已回收字节。

## 两条可比较路径

| 维度 | 冻结单条带 `freeze` | 短暂双写 `dualwrite` |
|---|---|---|
| 迁移期间写 | 闸门 `phase=freeze_copy`，写该带抛 `StripeFrozenError`（客户端短暂等待/重试） | 不阻塞：写旧条带 + 追加复制日志 |
| 拷贝镜像 | 冻结后旧带静止，拷贝即一致快照 | 拷贝与写交错；靠日志增量收敛 |
| 新版收敛 | 全量拷贝 + 回读 CRC 校验后直接原子切换 | 全量拷贝 + 按 `w0` 幂等回放日志 + 原子切换 |
| 旧位置 | 提交后 unlink 回收 | 同左 |
| 可观测指标 | 每带 `freeze_window_ms`、被闸门拒绝的写 | 每带日志记录数、`committed_log_seq`、`migration_ms` |
| 最终逻辑内容 | 与黄金镜像逐字节一致 | 与黄金镜像逐字节一致（`tests/test_comparison.py` 断言两路径 SHA-256 相同） |

工作负载是确定性的混合小范围覆盖计划（`workload.py`）：每带 6 个操作
（2 个 `pre`、1 个 `mid`、3 个 `post`），包含：

- 整 4 KiB 块覆盖（块头写入 `magic + 逻辑 LBA + 序号 + 种子`，供路由身份核对）；
- **1–220 字节的任意偏移小写**（只落在块体区域，不破坏 LBA 头），走
  读-改-写，日志记录的是 RMW 后的完整块镜像；
- 两 aligned 块的小范围写。

编排器（`harness.run_worker`）按条带顺序制造交错：`pre` 写 → 开始迁移 →
拷到一半（4/8）→ 执行 `mid` 写（仅 dualwrite）→ 拷完 → 校验 → 回放/提交 →
回收 → `post` 写（提交后直达 v2；freeze 路径的 mid 在闸门打开后执行）。

## 故障注入与恢复战役

`fault.py` 的 `FaultInjector` 支持两类注入，CLI 子进程使用 `os._exit(137)`
硬退出（无 Python 清理，模拟进程被杀；所有崩溃点都在已 fsync 的边界）：

- **崩溃点**：`after_meta_begin`、`after_copy_block`（可带 `--crash-block N`
  精确到拷贝块数，如 4=半带、6=第二批中途）、`after_copy_verify`、
  `after_replay_record`、`after_replay_drain`、`after_commit`、`after_unlink`；
  可指定 `--crash-stripe 2`。
- **目标短写**：`--short-json` 对 `v2/v1/log/meta` 各目标按"每 N 次写强制
  短写 K 字节"调度；`iolayer.pwrite_all` 循环补齐，元数据/日志同样走该层。

矩阵（`harness.case_definitions`，20 例）覆盖：两路径的干净运行（有/无短写）、
每个崩溃点、半带崩溃、**mid 写已入日志后在 block=6 崩溃**、重放中途崩溃、
以及"worker 崩 → recovery 进程再次在同一注入点退出 → 第二次 recovery 完成"的
重复崩溃（`freeze-recrash`、`dualwrite-recrash`、`dualwrite-replay-recrash`）。

每个用例的流水线全部是独立子进程：

```
init → plan → worker(可硬退出 137)
     → snapshot(before) + 复制 applied.log
     → recover(可再注入崩溃) → recover(完成)
     → snapshot(recovered)
     → apply-plan(补齐崩溃前未执行的计划写)
     → verify（全量扫描 + 256 次种子随机读）
```

**核对方法**（`harness.verify_recovery`）：

1. 黄金镜像 = 确定性基模 + 按**实际落盘的 `workload/applied.log`** 顺序重放
   （崩溃前的快照另存 `snapshots/applied-before.log`）；
2. 恢复前快照逐 LBA 记录 `crc32`、路由布局/文件/偏移、块头内嵌 LBA；
   断言其 CRC 与崩溃时刻黄金镜像一致——证明崩溃态下读路由正确
   （未提交带读旧带、已提交带读新带且数据已合并）；
3. 恢复后快照与恢复前逐块 CRC 必须完全相同（迁移/恢复不改变内容），
   整镜像 SHA-256 三处（before / recovered / expected-before）相等；
4. 全量 64 块逐字节比对最终黄金镜像，并校验块头 LBA 标记；
5. 256 次 `random.Random(20261207)` 随机读（一半随机块、一半 1–8192 字节
   任意区间）逐字节比对；
6. 输出逻辑地址映射迁移计数，如 `1->2->2: 48`（崩溃带及其后所有带恢复前在 v1、
   恢复后在 v2）与 `2->2->2: 16`（崩溃前已提交的前两条带）。

## 库 API 速览

```python
from stripe_migration import Volume, FaultInjector
from stripe_migration.mappings import Geometry

geo = Geometry(blocks=64, seed=1487)
vol = Volume.initialize("/tmp/my-vol", geo)     # 建卷并写基模（v1）
vol.write(offset=1234, data=b"small overwrite")  # 任意字节范围小写
vol.read_bytes(offset, length)                    # 跨块路由读
vol.migrate_stripe("dualwrite", g=2)              # 单带完整双写迁移
# 或分步：begin_dualwrite -> copy_stripe(half) -> write(...) ->
#         copy_stripe -> verify_copy -> enter_merge -> finalize_dualwrite -> reclaim
vol.recover(complete=True, strategy="dualwrite")  # 崩溃后重开调用
vol.close()
```

CLI 单步示例（手工注入半带崩溃）：

```bash
D=/tmp/demo; export PYTHONPATH=/workspace
python3 -m stripe_migration.cli init --dir $D
python3 -m stripe_migration.cli plan --dir $D
python3 -m stripe_migration.cli worker --dir $D --plan $D/plan.json \
    --strategy dualwrite --crash-point after_copy_block \
    --crash-stripe 2 --crash-block 4 \
    --short-json '{"v2":{"every":3,"length":1024},"log":{"every":4,"length":128},"meta":{"every":2,"length":64}}'
# 子进程以 137 退出；随后：
python3 -m stripe_migration.cli snapshot  --dir $D --out $D/snapshots/before.json \
    --applied-copy $D/snapshots/applied-before.log
python3 -m stripe_migration.cli recover   --dir $D --strategy dualwrite \
    --short-json '{"v2":{"every":3,"length":1024},"log":{"every":4,"length":128},"meta":{"every":2,"length":64}}'
python3 -m stripe_migration.cli snapshot  --dir $D --out $D/snapshots/recovered.json
python3 -m stripe_migration.cli apply-plan --dir $D --plan $D/plan.json
python3 -m stripe_migration.cli verify    --dir $D --plan $D/plan.json \
    --before-snap $D/snapshots/before.json --recovered-snap $D/snapshots/recovered.json \
    --before-applied $D/snapshots/applied-before.log --out $D/snapshots/verify.json
```

## 设计边界与说明

- 单卷单进程写者：`volume.lock` 用 `flock` 串行化打开者（崩溃后内核自动释放）；
  进程内每带 `RLock` 保证"日志排空 + 原子提交"与写路径互斥。
- 每次块写/日志/元数据都 fsync；测试卷很小，开销可忽略。
- 崩溃注入点选在持久化边界；`os._exit` 模拟进程退出（页缓存内容在进程退出后
  仍在，fsync 保证了我们声明的持久化顺序）。
- 校验值体系：逐块 CRC32（快照/报告）+ 整镜像 SHA-256 + 逐字节黄金比对；
  块头内嵌 LBA 用于直接证明逻辑地址路由正确。
- 工作负载的字节小写避开块头 32 字节，因此所有块在任意时刻都保留可核对的
  LBA 标记；真实通用卷中该标记应由上层内容负责，本原型用它让路由错误立刻显形。

## 测试

```bash
python3 -m unittest discover -s tests -v     # 22 个测试
```

覆盖：两套映射的偏移公式/唯一性/往返、日志帧与残尾恢复、元数据原子提交、
强制短写下的 write-all、冻结闸门与半带恢复、双写交错合并、8 个崩溃边界的
进程内恢复、双重崩溃、两路径黄金镜像一致性、以及 2 个真实子进程 E2E。
