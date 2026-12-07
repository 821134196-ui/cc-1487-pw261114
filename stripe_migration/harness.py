"""Scenario orchestration and end-to-end verification.

This module drives the exact injection campaign requested by the task:

* a worker process executes a deterministic mixed write plan while migrating
  stripes with one of the two paths and may die via a real ``os._exit(137)`` at
  a configured boundary;
* a pre-recovery snapshot records per-LBA routed checksums and logical->physical
  mapping (the crashed volume is observed without recovery);
* a recovery process resumes/completes migration (it may itself be crashed once
  more, proving repeated restart safety);
* a post-recovery snapshot is taken;
* the remaining planned writes are applied through the recovered volume;
* verification performs a full block scan plus seeded random byte/block reads
  and compares checksums and mapping transitions before/after recovery against
  the applied-write journal (the ground truth).

The :func:`run_matrix` entry point spawns every phase as a fresh Python
subprocess so process-exit injection is genuine.
"""

from __future__ import annotations

import hashlib
import json
import os
import random
import shutil
import subprocess
import sys
import tempfile
import time
from collections import Counter
from pathlib import Path
from typing import Any, Optional

from .constants import (
    APPLIED_LOG,
    BLOCK_BYTES,
    CRASH_EXIT_CODE,
    DEFAULT_BLOCKS,
    DEFAULT_SEED,
    GROUP_BLOCKS,
    SNAPSHOT_DIR,
    WORKLOAD_DIR,
)
from .content import (
    apply_op_to_image,
    block_crcs,
    build_base_image,
    crc32_bytes,
    read_block_header,
)
from .fault import FaultInjector
from .iolayer import append_jsonl, atomic_write_json, read_json, read_jsonl
from .mappings import Geometry
from .volume import Volume
from .workload import (
    TIMING_MID,
    TIMING_POST,
    WriteOp,
    build_plan,
    load_plan,
    ops_by_stripe,
    save_plan,
)

REPO_ROOT = Path(__file__).resolve().parent.parent
MATRIX_REPORT_JSON = REPO_ROOT / "verification-report.json"
MATRIX_REPORT_MD = REPO_ROOT / "verification-report.md"

CRASH_STRIPE = 2
HALF_BLOCK = GROUP_BLOCKS // 2

# Deterministic short-write schedule applied to every durable destination.
SHORT_RULES: dict[str, dict] = {
    "v2": {"every": 3, "length": 1024},
    "v1": {"every": 5, "length": 512},
    "log": {"every": 4, "length": 128},
    "meta": {"every": 2, "length": 64},
}

RANDOM_READS = 256
RANDOM_SEED = 20261207


# --------------------------------------------------------------------------- #
# In-process command implementations (also invoked by the CLI)
# --------------------------------------------------------------------------- #
def cmd_init(directory: str, blocks: int = DEFAULT_BLOCKS, seed: int = DEFAULT_SEED,
             fault: Optional[FaultInjector] = None) -> dict:
    if os.path.exists(os.path.join(directory, "meta", "state.json")):
        raise FileExistsError(f"volume already initialized at {directory}")
    geo = Geometry(blocks=blocks, seed=seed)
    vol = Volume.initialize(directory, geo, fault=fault)
    space = vol.space_report()
    vol.close()
    return {"dir": directory, "blocks": blocks, "seed": seed,
            "groups": geo.group_count, "space": space}


def cmd_plan(directory: str, out_path: Optional[str] = None,
             seed: Optional[int] = None) -> str:
    state_path = os.path.join(directory, "meta", "state.json")
    state = read_json(state_path)
    geo = Geometry.from_dict(state["geometry"])
    use_seed = geo.seed if seed is None else seed
    ops = build_plan(geo, use_seed)
    out_path = out_path or os.path.join(directory, "plan.json")
    save_plan(ops, out_path)
    return out_path


def _execute_op(vol: Volume, op: WriteOp, applied_path: str, events: dict) -> None:
    vol.write(op.offset, op.data)
    append_jsonl(applied_path, op.to_dict())
    events["applied_writes"] = events.get("applied_writes", 0) + 1


def _fault_from_args(crash_point: Optional[str], crash_stripe: Optional[int],
                     crash_block: Optional[int], crash_seq: Optional[int],
                     short_json: Optional[str], exit_on_crash: bool = True) -> FaultInjector:
    config: dict[str, Any] = {}
    if crash_point:
        config["crash"] = {"point": crash_point, "stripe": crash_stripe,
                           "block": crash_block, "seq": crash_seq}
    if short_json:
        config["short_writes"] = json.loads(short_json)
    return FaultInjector.from_config(config or None, exit_on_crash=exit_on_crash)


def run_worker(directory: str, plan_path: str, strategy: str,
               fault: Optional[FaultInjector] = None) -> dict:
    """Choreograph one worker run.  May hard-exit via the fault injector."""
    fault = fault or FaultInjector()
    plan = load_plan(plan_path)
    vol = Volume.open(directory, fault=fault)
    geo = vol.geo
    applied_path = os.path.join(directory, WORKLOAD_DIR, APPLIED_LOG)
    os.makedirs(os.path.dirname(applied_path), exist_ok=True)
    grouped = ops_by_stripe(plan)
    events: dict[str, Any] = {"strategy": strategy, "applied_writes": 0,
                              "stripes": [], "crash_hits": []}
    t_start = time.perf_counter()
    try:
        for g in range(geo.group_count):
            ops = grouped.get(g, [])
            pre = [o for o in ops if o.timing == "pre"]
            mid = [o for o in ops if o.timing == TIMING_MID]
            post = [o for o in ops if o.timing == TIMING_POST]
            se: dict[str, Any] = {"g": g}
            for op in pre:
                _execute_op(vol, op, applied_path, events)

            t0 = time.perf_counter()
            if strategy == "freeze":
                vol.begin_freeze(g)
                half = geo.group_blocks // 2
                vol.copy_stripe(g, target_blocks=half)
                vol.copy_stripe(g)
                vol.verify_copy(g)
                vol.commit_freeze(g)
                vol.reclaim(g)
                se["freeze_window_ms"] = round((time.perf_counter() - t0) * 1000, 3)
                # Mid-plan writes are performed after the gate opens again and
                # are routed straight to v2.
                for op in sorted(mid + post, key=lambda o: o.seq):
                    _execute_op(vol, op, applied_path, events)
            elif strategy == "dualwrite":
                vol.begin_dualwrite(g)
                half = geo.group_blocks // 2
                vol.copy_stripe(g, target_blocks=half)
                # Writes while the stripe is half-copied: old + replication log.
                for op in mid:
                    _execute_op(vol, op, applied_path, events)
                vol.copy_stripe(g)
                vol.verify_copy(g)
                vol.enter_merge(g)
                w1 = vol.finalize_dualwrite(g)
                vol.reclaim(g)
                se["committed_log_seq"] = w1
                se["log_records_for_stripe"] = vol.log.record_count(stripe=g)
                se["migration_ms"] = round((time.perf_counter() - t0) * 1000, 3)
                for op in post:
                    _execute_op(vol, op, applied_path, events)
            else:
                raise ValueError(f"unknown strategy {strategy!r}")

            rec = vol.meta.get(g)
            se.update({"phase": rec.phase, "committed": rec.committed,
                        "reclaimed": rec.reclaimed, "copy_blocks": rec.copy_blocks})
            events["stripes"].append(se)
        events["duration_ms"] = round((time.perf_counter() - t_start) * 1000, 3)
        events["fault_stats"] = fault.stats()
        events["crash_hits"] = fault.crash_hits
        events_path = os.path.join(directory, "events", "worker-events.json")
        atomic_write_json(events_path, events)
    finally:
        vol.close()
    return events


def build_snapshot(directory: str, out_path: str,
                   applied_copy: Optional[str] = None) -> dict:
    """Observe the volume through current routing without recovering it."""
    vol = Volume.open(directory)
    try:
        geo = vol.geo
        entries = []
        img_hash = hashlib.sha256()
        for lba in range(geo.blocks):
            route = vol.route_block(lba)
            data = vol.read_block(lba)
            img_hash.update(data)
            hdr = read_block_header(data)
            entries.append({
                "lba": lba,
                "crc32": crc32_bytes(data),
                "route_layout": route.layout,
                "path": route.rel_path,
                "offset": route.offset,
                "stripe": route.stripe,
                "magic_ok": hdr["magic_ok"],
                "embedded_lba": hdr["embedded_lba"],
                "lba_match": hdr["embedded_lba"] == lba,
            })
        snap = {
            "version": 1,
            "ts": time.time(),
            "meta_seq": vol.state.meta_seq,
            "geometry": geo.to_dict(),
            "stripes": vol.stripe_summary(),
            "blocks": entries,
            "sha256_image": img_hash.hexdigest(),
        }
        atomic_write_json(out_path, snap)
    finally:
        vol.close()
    if applied_copy is not None:
        src = os.path.join(directory, WORKLOAD_DIR, APPLIED_LOG)
        os.makedirs(os.path.dirname(applied_copy), exist_ok=True)
        with open(src, "rb") as fh:
            payload = fh.read()
        fd = os.open(applied_copy, os.O_RDWR | os.O_CREAT | os.O_TRUNC, 0o644)
        try:
            os.write(fd, payload)
            os.fsync(fd)
        finally:
            os.close(fd)
    return snap


def run_recovery(directory: str, strategy: str,
                 fault: Optional[FaultInjector] = None) -> dict:
    fault = fault or FaultInjector()
    vol = Volume.open(directory, fault=fault)
    try:
        summary = vol.recover(complete=True, strategy=strategy)
        result = {"summary": summary, "stripes": vol.stripe_summary(),
                  "space": vol.space_report(), "fault_stats": fault.stats()}
        atomic_write_json(os.path.join(directory, "recovery-result.json"), result)
        return result
    finally:
        vol.close()


def apply_remaining_plan(directory: str, plan_path: str) -> dict:
    plan = load_plan(plan_path)
    applied_path = os.path.join(directory, WORKLOAD_DIR, APPLIED_LOG)
    done = {int(r["seq"]) for r in read_jsonl(applied_path)}
    vol = Volume.open(directory)
    applied = 0
    try:
        for op in plan:
            if op.seq in done:
                continue
            vol.write(op.offset, op.data)
            append_jsonl(applied_path, op.to_dict())
            applied += 1
        return {"newly_applied": applied, "total_plan": len(plan)}
    finally:
        vol.close()


# --------------------------------------------------------------------------- #
# Verification
# --------------------------------------------------------------------------- #
def expected_image(blocks: int, seed: int, ops: list[WriteOp],
                   block_bytes: int = BLOCK_BYTES) -> bytearray:
    img = build_base_image(blocks, seed, block_bytes)
    for op in ops:
        apply_op_to_image(img, op.offset, op.data)
    return img


def verify_recovery(directory: str, plan_path: str, before_snap_path: str,
                    recovered_snap_path: str, before_applied_path: str,
                    out_path: str, random_seed: int = RANDOM_SEED,
                    random_reads: int = RANDOM_READS) -> dict:
    plan = load_plan(plan_path)
    state = read_json(os.path.join(directory, "meta", "state.json"))
    geo = Geometry.from_dict(state["geometry"])

    applied_records = read_jsonl(os.path.join(directory, WORKLOAD_DIR, APPLIED_LOG))
    applied_ops = [WriteOp.from_dict(r) for r in applied_records]
    expected_final = expected_image(geo.blocks, geo.seed, applied_ops, geo.block_bytes)
    expected_plan = expected_image(geo.blocks, geo.seed, plan, geo.block_bytes)
    journal_matches_plan = bytes(expected_final) == bytes(expected_plan)
    applied_seqs = sorted(o.seq for o in applied_ops)
    plan_seqs = sorted(o.seq for o in plan)

    before_records = read_jsonl(before_applied_path)
    expected_before = expected_image(
        geo.blocks, geo.seed, [WriteOp.from_dict(r) for r in before_records],
        geo.block_bytes)
    expected_before_crc = block_crcs(bytes(expected_before), geo.block_bytes)
    expected_final_crc = block_crcs(bytes(expected_final), geo.block_bytes)

    before = read_json(before_snap_path)
    recovered = read_json(recovered_snap_path)

    errors: list[str] = []
    random_checks: list[dict] = []

    vol = Volume.open(directory)
    try:
        actual = bytearray()
        final_routes = Counter()
        header_failures = []
        for lba in range(geo.blocks):
            data = vol.read_block(lba)
            actual.extend(data)
            route = vol.route_block(lba)
            final_routes[route.layout] += 1
            if data != bytes(expected_final[lba * geo.block_bytes:(lba + 1) * geo.block_bytes]):
                errors.append(f"block {lba} content mismatch after recovery")
            hdr = read_block_header(data)
            if not hdr["magic_ok"] or hdr["embedded_lba"] != lba:
                header_failures.append({"lba": lba, "header": hdr})
        if header_failures:
            errors.append(f"{len(header_failures)} blocks failed LBA routing marker: "
                          f"{header_failures[:3]}")

        # Seeded random reads after recovery: mixed block and arbitrary byte ranges.
        rng = random.Random(random_seed)
        vol_bytes = geo.volume_bytes
        for i in range(random_reads):
            if rng.random() < 0.5:
                lba = rng.randrange(geo.blocks)
                data = vol.read_block(lba)
                exp = bytes(expected_final[lba * geo.block_bytes:(lba + 1) * geo.block_bytes])
                kind = "block"
                desc = f"lba={lba}"
            else:
                length = rng.randint(1, min(8192, vol_bytes))
                offset = rng.randrange(0, vol_bytes - length + 1)
                data = vol.read_bytes(offset, length)
                exp = bytes(expected_final[offset:offset + length])
                kind = "byte-range"
                desc = f"offset={offset} len={length}"
            ok = data == exp
            random_checks.append({"i": i, "kind": kind, "desc": desc, "ok": ok,
                                  "crc32": crc32_bytes(data)})
            if not ok:
                errors.append(f"random read #{i} ({kind} {desc}) mismatch")
                if len([e for e in errors if e.startswith("random read")]) >= 5:
                    break
    finally:
        vol.close()

    final_crc = block_crcs(bytes(actual), geo.block_bytes)
    before_crc = [b["crc32"] for b in before["blocks"]]
    recovered_crc = [b["crc32"] for b in recovered["blocks"]]

    # Before-recovery routing must already return the crash-time logical image
    # (old stripes kept all writes; committed stripes carried merged data).
    before_vs_expected = (before_crc == expected_before_crc)
    recovered_vs_before = (recovered_crc == before_crc)
    recovered_vs_expected_before = (recovered_crc == expected_before_crc)
    final_vs_expected = (final_crc == expected_final_crc)

    if not before_vs_expected:
        bad = [lba for lba, (a, b) in enumerate(zip(before_crc, expected_before_crc)) if a != b]
        errors.append(f"pre-recovery snapshot CRC differs from applied journal at LBAs {bad[:10]}")
    if not recovered_vs_before:
        bad = [lba for lba, (a, b) in enumerate(zip(recovered_crc, before_crc)) if a != b]
        errors.append(f"recovery changed content CRC at LBAs {bad[:10]}")
    if not final_vs_expected:
        errors.append("final scan CRC differs from full plan image")
    if not journal_matches_plan:
        errors.append("applied journal replay does not match full plan order image")
    if final_routes.get(2, 0) != geo.blocks:
        errors.append(f"not all blocks route via v2 after recovery: {dict(final_routes)}")

    # Mapping transition table: logical address -> route before / recovered / final.
    transitions = Counter()
    mapping_rows = []
    for lba, bentry in enumerate(before["blocks"]):
        rentry = recovered["blocks"][lba]
        final_layout = 2  # asserted above via routing scan
        key = (bentry["route_layout"], rentry["route_layout"], final_layout)
        transitions[key] += 1
        mapping_rows.append({
            "lba": lba,
            "before": {"layout": bentry["route_layout"], "path": bentry["path"],
                       "offset": bentry["offset"], "crc32": bentry["crc32"],
                       "lba_match": bentry["lba_match"]},
            "recovered": {"layout": rentry["route_layout"], "path": rentry["path"],
                          "offset": rentry["offset"], "crc32": rentry["crc32"],
                          "lba_match": rentry["lba_match"]},
            "final_layout": final_layout,
            "crc_stable_before_after_recovery": bentry["crc32"] == rentry["crc32"],
        })

    before_lba_markers_ok = all(b["lba_match"] for b in before["blocks"])
    recovered_lba_markers_ok = all(b["lba_match"] for b in recovered["blocks"])
    if not before_lba_markers_ok:
        errors.append("some pre-recovery routed reads carried wrong embedded LBA")
    if not recovered_lba_markers_ok:
        errors.append("some post-recovery routed reads carried wrong embedded LBA")

    random_ok = all(c["ok"] for c in random_checks)
    report = {
        "ok": not errors,
        "errors": errors,
        "geometry": geo.to_dict(),
        "checks": {
            "blocks": geo.blocks,
            "plan_ops": len(plan),
            "applied_ops": len(applied_ops),
            "journal_matches_plan_image": journal_matches_plan,
            "before_crc_matches_applied_journal": before_vs_expected,
            "recovered_crc_matches_before": recovered_vs_before,
            "recovered_crc_matches_before_image": recovered_vs_expected_before,
            "final_crc_matches_plan_image": final_vs_expected,
            "before_lba_markers_ok": before_lba_markers_ok,
            "recovered_lba_markers_ok": recovered_lba_markers_ok,
            "random_reads_total": random_reads,
            "random_reads_passed": sum(1 for c in random_checks if c["ok"]),
            "random_reads_all_ok": random_ok,
            "final_route_layouts": dict(final_routes),
            "mapping_transitions": {f"{k[0]}->{k[1]}->{k[2]}": v
                                    for k, v in sorted(transitions.items())},
        },
        "sha256": {
            "before_recovery": before["sha256_image"],
            "after_recovery_snapshot": recovered["sha256_image"],
            "expected_before": hashlib.sha256(bytes(expected_before)).hexdigest(),
            "final_expected": hashlib.sha256(bytes(expected_final)).hexdigest(),
        },
        "random_read_samples": random_checks[:20],
        "mapping_rows": mapping_rows,
    }
    atomic_write_json(out_path, report)
    return report


# --------------------------------------------------------------------------- #
# Matrix (real subprocesses)
# --------------------------------------------------------------------------- #
def _cli_args(*args: str) -> list[str]:
    return [sys.executable, "-m", "stripe_migration.cli", *args]


def _run_cli(args: list[str], timeout: int = 300) -> subprocess.CompletedProcess:
    env = os.environ.copy()
    env["PYTHONPATH"] = str(REPO_ROOT) + (os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else "")
    return subprocess.run(_cli_args(*args), cwd=str(REPO_ROOT), env=env,
                          capture_output=True, text=True, timeout=timeout)


def _crash_args(crash: Optional[dict]) -> list[str]:
    if not crash:
        return []
    args = ["--crash-point", crash["point"],
            "--crash-stripe", str(crash.get("stripe", CRASH_STRIPE))]
    if crash.get("block") is not None:
        args += ["--crash-block", str(crash["block"])]
    if crash.get("seq") is not None:
        args += ["--crash-seq", str(crash["seq"])]
    return args


def _short_args(short: bool) -> list[str]:
    if not short:
        return []
    return ["--short-json", json.dumps(SHORT_RULES)]


def case_definitions() -> list[dict]:
    cp = lambda point, block=None, seq=None: {"point": point, "stripe": CRASH_STRIPE,
                                              "block": block, "seq": seq}
    return [
        {"name": "freeze-clean-nofault", "strategy": "freeze", "crash": None, "short": False},
        {"name": "freeze-clean-short", "strategy": "freeze", "crash": None, "short": True},
        {"name": "freeze-begin", "strategy": "freeze",
         "crash": cp("after_meta_begin"), "short": True},
        {"name": "freeze-halfcopy", "strategy": "freeze",
         "crash": cp("after_copy_block", block=HALF_BLOCK), "short": True},
        {"name": "freeze-verify", "strategy": "freeze",
         "crash": cp("after_copy_verify"), "short": True},
        {"name": "freeze-commit", "strategy": "freeze",
         "crash": cp("after_commit"), "short": True},
        {"name": "freeze-unlink", "strategy": "freeze",
         "crash": cp("after_unlink"), "short": True},
        {"name": "freeze-recrash", "strategy": "freeze",
         "crash": cp("after_copy_block", block=HALF_BLOCK), "short": True,
         "recovery_crash": cp("after_copy_block", block=HALF_BLOCK)},
        {"name": "dualwrite-clean-nofault", "strategy": "dualwrite", "crash": None, "short": False},
        {"name": "dualwrite-clean-short", "strategy": "dualwrite", "crash": None, "short": True},
        {"name": "dualwrite-begin", "strategy": "dualwrite",
         "crash": cp("after_meta_begin"), "short": True},
        {"name": "dualwrite-halfcopy", "strategy": "dualwrite",
         "crash": cp("after_copy_block", block=HALF_BLOCK), "short": True},
        # Mid-migration small writes have already hit the old stripe + log; the
        # crash then fires during the *second* copy pass at block 6 (after the
        # half-copy hook window), so recovery must re-copy and replay deltas.
        {"name": "dualwrite-midwrite-crash", "strategy": "dualwrite",
         "crash": cp("after_copy_block", block=6), "short": True},
        {"name": "dualwrite-verify", "strategy": "dualwrite",
         "crash": cp("after_copy_verify"), "short": True},
        {"name": "dualwrite-replay", "strategy": "dualwrite",
         "crash": cp("after_replay_record"), "short": True},
        {"name": "dualwrite-drain", "strategy": "dualwrite",
         "crash": cp("after_replay_drain"), "short": True},
        {"name": "dualwrite-commit", "strategy": "dualwrite",
         "crash": cp("after_commit"), "short": True},
        {"name": "dualwrite-unlink", "strategy": "dualwrite",
         "crash": cp("after_unlink"), "short": True},
        # Worker dies at half copy (no delta records yet); the recovery process
        # itself then dies at the same copy boundary; a second recovery finishes.
        {"name": "dualwrite-recrash", "strategy": "dualwrite",
         "crash": cp("after_copy_block", block=HALF_BLOCK), "short": True,
         "recovery_crash": cp("after_copy_block", block=HALF_BLOCK)},
        # Worker dies mid log-replay (stripe-2 delta records exist); recovery dies
        # at the first replay record again; a second recovery converges.
        {"name": "dualwrite-replay-recrash", "strategy": "dualwrite",
         "crash": cp("after_replay_record"), "short": True,
         "recovery_crash": cp("after_replay_record")},
    ]


class CaseFailure(RuntimeError):
    pass


def run_case(case: dict, work_root: Optional[str] = None,
             random_seed: int = RANDOM_SEED) -> dict:
    name = case["name"]
    root = work_root or tempfile.mkdtemp(prefix="smig-matrix-")
    os.makedirs(root, exist_ok=True)
    directory = tempfile.mkdtemp(prefix=f"case-{name}-", dir=root)
    t0 = time.perf_counter()
    result: dict[str, Any] = {"name": name, "strategy": case["strategy"],
                              "dir": directory, "ok": False, "steps": [],
                              "short": bool(case.get("short", False)),
                              "crash_point": (case.get("crash") or {}).get("point"),
                              "recovery_crash_point": (case.get("recovery_crash") or {}).get("point")}

    def step(label: str, args: list[str], expected_rc=(0,), timeout: int = 300):
        proc = _run_cli(args, timeout=timeout)
        result["steps"].append({"label": label, "rc": proc.returncode,
                                "stdout_tail": proc.stdout[-800:],
                                "stderr_tail": proc.stderr[-1600:]})
        if proc.returncode not in expected_rc:
            raise CaseFailure(
                f"[{name}] step {label} failed rc={proc.returncode}\n"
                f"STDOUT:\n{proc.stdout[-2000:]}\nSTDERR:\n{proc.stderr[-3000:]}")
        return proc

    try:
        step("init", ["init", "--dir", directory, "--blocks", str(DEFAULT_BLOCKS),
                      "--seed", str(DEFAULT_SEED)])
        plan_path = os.path.join(directory, "plan.json")
        step("plan", ["plan", "--dir", directory, "--path", plan_path])

        worker_args = ["worker", "--dir", directory, "--plan", plan_path,
                       "--strategy", case["strategy"]]
        worker_args += _crash_args(case.get("crash")) + _short_args(case.get("short", False))
        expected_worker_rc = (CRASH_EXIT_CODE if case.get("crash") else 0,)
        wproc = step("worker", worker_args, expected_rc=expected_worker_rc)
        result["worker_rc"] = wproc.returncode

        before_snap = os.path.join(directory, SNAPSHOT_DIR, "before.json")
        before_applied = os.path.join(directory, SNAPSHOT_DIR, "applied-before.log")
        step("snapshot-before", ["snapshot", "--dir", directory, "--out", before_snap,
                                 "--applied-copy", before_applied])

        rec_args = ["recover", "--dir", directory, "--strategy", case["strategy"]]
        rec_args += _short_args(case.get("short", False))
        if case.get("recovery_crash"):
            rc_args = ["recover", "--dir", directory, "--strategy", case["strategy"]]
            rc_args += _crash_args(case["recovery_crash"]) + _short_args(case.get("short", False))
            rcrash = step("recover-crash", rc_args, expected_rc=(CRASH_EXIT_CODE,))
            result["recovery_crash_rc"] = rcrash.returncode
        step("recover", rec_args)

        recovered_snap = os.path.join(directory, SNAPSHOT_DIR, "recovered.json")
        step("snapshot-recovered", ["snapshot", "--dir", directory, "--out", recovered_snap])

        step("apply-plan", ["apply-plan", "--dir", directory, "--plan", plan_path])

        report_path = os.path.join(directory, SNAPSHOT_DIR, "verify-report.json")
        vproc = step("verify", [
            "verify", "--dir", directory, "--plan", plan_path,
            "--before-snap", before_snap, "--recovered-snap", recovered_snap,
            "--before-applied", before_applied, "--out", report_path,
            "--random-seed", str(random_seed), "--random-reads", str(RANDOM_READS),
        ])
        report = read_json(report_path)
        result["verify_report"] = report
        result["ok"] = bool(report.get("ok")) and vproc.returncode == 0
        result["duration_s"] = round(time.perf_counter() - t0, 2)
        if not result["ok"]:
            result["error"] = "; ".join(report.get("errors", ["verify returned failure"]))
    except CaseFailure as exc:
        result["ok"] = False
        result["duration_s"] = round(time.perf_counter() - t0, 2)
        result["error"] = str(exc)
    except Exception as exc:  # noqa: BLE001 - matrix must aggregate every case
        result["ok"] = False
        result["duration_s"] = round(time.perf_counter() - t0, 2)
        result["error"] = f"{type(exc).__name__}: {exc}"
    return result


def run_matrix(work_root: Optional[str] = None, only: Optional[list[str]] = None) -> dict:
    work_root = work_root or tempfile.mkdtemp(prefix="smig-matrix-root-", dir="/tmp")
    os.makedirs(work_root, exist_ok=True)
    cases = case_definitions()
    if only:
        wanted = set(only)
        cases = [c for c in cases if c["name"] in wanted]
    results = [run_case(c, work_root=work_root) for c in cases]
    passed = sum(1 for r in results if r["ok"])
    report = {"total": len(results), "passed": passed, "failed": len(results) - passed,
             "work_root": work_root, "results": results}
    atomic_write_json(str(MATRIX_REPORT_JSON), report)
    _write_markdown(report)
    return report


def _write_markdown(report: dict) -> None:
    lines = [
        "# 条带迁移故障注入验证报告",
        "",
        f"用例总数 {report['total']}，通过 {report['passed']}，失败 {report['failed']}。",
        "",
        "| 用例 | 路径 | 崩溃点 | 退出码 | 短写注入 | 耗时(s) | 结果 | 关键核对 |",
        "|---|---|---|---|---|---|---|---|",
    ]
    for r in report["results"]:
        vr = r.get("verify_report") or {}
        checks = vr.get("checks", {})
        crash_point = r.get("crash_point") or "clean"
        key = []
        if checks:
            key.append(f"CRC前后一致={checks.get('recovered_crc_matches_before')}")
            key.append(f"随机读={checks.get('random_reads_passed')}/{checks.get('random_reads_total')}")
            trans = checks.get("mapping_transitions", {})
            key.append("映射=" + ",".join(f"{k}:{v}" for k, v in trans.items()))
        status = "PASS" if r["ok"] else "FAIL"
        lines.append(
            f"| {r['name']} | {r['strategy']} | {crash_point} | "
            f"{r.get('worker_rc', '-')} | {'yes' if r.get('short') else 'no'} | "
            f"{r.get('duration_s', '-')} | {status} | "
            f"{'；'.join(key) or r.get('error', '')} |"
        )
    lines += ["", "## 失败详情", ""]
    for r in report["results"]:
        if not r["ok"]:
            lines.append(f"### {r['name']}")
            lines.append("```")
            lines.append(r.get("error", "unknown"))
            lines.append("```")
    MATRIX_REPORT_MD.write_text("\n".join(lines) + "\n", encoding="utf-8")
