# 条带迁移故障注入验证报告

用例总数 20，通过 20，失败 0。

| 用例 | 路径 | 崩溃点 | 退出码 | 短写注入 | 耗时(s) | 结果 | 关键核对 |
|---|---|---|---|---|---|---|---|
| freeze-clean-nofault | freeze | clean | 0 | no | 3.43 | PASS | CRC前后一致=True；随机读=256/256；映射=2->2->2:64 |
| freeze-clean-short | freeze | clean | 0 | yes | 3.6 | PASS | CRC前后一致=True；随机读=256/256；映射=2->2->2:64 |
| freeze-begin | freeze | after_meta_begin | 137 | yes | 3.96 | PASS | CRC前后一致=True；随机读=256/256；映射=1->2->2:48,2->2->2:16 |
| freeze-halfcopy | freeze | after_copy_block | 137 | yes | 3.94 | PASS | CRC前后一致=True；随机读=256/256；映射=1->2->2:48,2->2->2:16 |
| freeze-verify | freeze | after_copy_verify | 137 | yes | 3.84 | PASS | CRC前后一致=True；随机读=256/256；映射=1->2->2:48,2->2->2:16 |
| freeze-commit | freeze | after_commit | 137 | yes | 3.76 | PASS | CRC前后一致=True；随机读=256/256；映射=1->2->2:40,2->2->2:24 |
| freeze-unlink | freeze | after_unlink | 137 | yes | 3.84 | PASS | CRC前后一致=True；随机读=256/256；映射=1->2->2:40,2->2->2:24 |
| freeze-recrash | freeze | after_copy_block | 137 | yes | 3.75 | PASS | CRC前后一致=True；随机读=256/256；映射=1->2->2:48,2->2->2:16 |
| dualwrite-clean-nofault | dualwrite | clean | 0 | no | 4.97 | PASS | CRC前后一致=True；随机读=256/256；映射=2->2->2:64 |
| dualwrite-clean-short | dualwrite | clean | 0 | yes | 20.54 | PASS | CRC前后一致=True；随机读=256/256；映射=2->2->2:64 |
| dualwrite-begin | dualwrite | after_meta_begin | 137 | yes | 11.08 | PASS | CRC前后一致=True；随机读=256/256；映射=1->2->2:48,2->2->2:16 |
| dualwrite-halfcopy | dualwrite | after_copy_block | 137 | yes | 3.91 | PASS | CRC前后一致=True；随机读=256/256；映射=1->2->2:48,2->2->2:16 |
| dualwrite-midwrite-crash | dualwrite | after_copy_block | 137 | yes | 3.77 | PASS | CRC前后一致=True；随机读=256/256；映射=1->2->2:48,2->2->2:16 |
| dualwrite-verify | dualwrite | after_copy_verify | 137 | yes | 3.84 | PASS | CRC前后一致=True；随机读=256/256；映射=1->2->2:48,2->2->2:16 |
| dualwrite-replay | dualwrite | after_replay_record | 137 | yes | 3.9 | PASS | CRC前后一致=True；随机读=256/256；映射=1->2->2:48,2->2->2:16 |
| dualwrite-drain | dualwrite | after_replay_drain | 137 | yes | 4.04 | PASS | CRC前后一致=True；随机读=256/256；映射=1->2->2:48,2->2->2:16 |
| dualwrite-commit | dualwrite | after_commit | 137 | yes | 3.72 | PASS | CRC前后一致=True；随机读=256/256；映射=1->2->2:40,2->2->2:24 |
| dualwrite-unlink | dualwrite | after_unlink | 137 | yes | 3.74 | PASS | CRC前后一致=True；随机读=256/256；映射=1->2->2:40,2->2->2:24 |
| dualwrite-recrash | dualwrite | after_copy_block | 137 | yes | 4.02 | PASS | CRC前后一致=True；随机读=256/256；映射=1->2->2:48,2->2->2:16 |
| dualwrite-replay-recrash | dualwrite | after_replay_record | 137 | yes | 4.16 | PASS | CRC前后一致=True；随机读=256/256；映射=1->2->2:48,2->2->2:16 |

## 失败详情

