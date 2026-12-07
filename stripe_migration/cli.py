"""Command-line interface for the stripe migration verification campaign.

Subcommands are each meant to run as a separate process in the crash campaign:

    python -m stripe_migration.cli init       --dir D [--blocks N] [--seed S]
    python -m stripe_migration.cli plan       --dir D [--path P]
    python -m stripe_migration.cli worker      --dir D --plan P --strategy freeze|dualwrite \
                                               [crash/short-write injection args]
    python -m stripe_migration.cli snapshot    --dir D --out S [--applied-copy J]
    python -m stripe_migration.cli recover    --dir D --strategy S [injection args]
    python -m stripe_migration.cli apply-plan --dir D --plan P
    python -m stripe_migration.cli verify     --dir D --plan P --before-snap B \
                                               --recovered-snap R --before-applied A --out O
    python -m stripe_migration.cli matrix       [--work-root D] [--only NAME ...]
"""

from __future__ import annotations

import argparse
import json
import sys
from typing import Optional

from . import __version__
from .fault import FaultInjector
from .harness import (
    RANDOM_READS,
    RANDOM_SEED,
    apply_remaining_plan,
    build_snapshot,
    cmd_init,
    cmd_plan,
    run_matrix,
    run_recovery,
    run_worker,
    verify_recovery,
)


def _add_injection_args(p: argparse.ArgumentParser) -> None:
    p.add_argument("--crash-point", default=None,
                   help="crash boundary name, e.g. after_copy_block / after_commit")
    p.add_argument("--crash-stripe", type=int, default=None, help="stripe group id to crash on")
    p.add_argument("--crash-block", type=int, default=None, help="copy progress (blocks) to crash at")
    p.add_argument("--crash-seq", type=int, default=None, help="log sequence to crash at")
    p.add_argument("--short-json", default=None,
                   help='JSON short-write rules, e.g. \'{"v2":{"every":3,"length":1024}}\'')


def _fault_from_args(args: argparse.Namespace) -> FaultInjector:
    config = None
    if args.crash_point or args.short_json:
        config = {}
        if args.crash_point:
            config["crash"] = {"point": args.crash_point, "stripe": args.crash_stripe,
                               "block": args.crash_block, "seq": args.crash_seq}
        if args.short_json:
            config["short_writes"] = json.loads(args.short_json)
    return FaultInjector.from_config(config)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="stripe_migration",
        description="Two stripe mappings with crash-safe migration and verification")
    parser.add_argument("--version", action="version", version=f"stripe_migration {__version__}")
    sub = parser.add_subparsers(dest="command", required=True)

    p_init = sub.add_parser("init", help="create a volume with base pattern (layout v1)")
    p_init.add_argument("--dir", required=True)
    p_init.add_argument("--blocks", type=int, default=64)
    p_init.add_argument("--seed", type=int, default=1487)

    p_plan = sub.add_parser("plan", help="generate the deterministic write plan")
    p_plan.add_argument("--dir", required=True)
    p_plan.add_argument("--path", default=None)
    p_plan.add_argument("--seed", type=int, default=None)

    p_worker = sub.add_parser("worker", help="run scripted workload + migration (may crash-exit)")
    p_worker.add_argument("--dir", required=True)
    p_worker.add_argument("--plan", required=True)
    p_worker.add_argument("--strategy", choices=["freeze", "dualwrite"], required=True)
    _add_injection_args(p_worker)

    p_snap = sub.add_parser("snapshot", help="observe routed checksums/mapping without recovery")
    p_snap.add_argument("--dir", required=True)
    p_snap.add_argument("--out", required=True)
    p_snap.add_argument("--applied-copy", default=None)

    p_rec = sub.add_parser("recover", help="recover and complete migration")
    p_rec.add_argument("--dir", required=True)
    p_rec.add_argument("--strategy", choices=["freeze", "dualwrite"], default="dualwrite")
    _add_injection_args(p_rec)

    p_apply = sub.add_parser("apply-plan", help="apply plan ops missing from the applied journal")
    p_apply.add_argument("--dir", required=True)
    p_apply.add_argument("--plan", required=True)

    p_ver = sub.add_parser("verify", help="compare checksums/mappings before/after recovery")
    p_ver.add_argument("--dir", required=True)
    p_ver.add_argument("--plan", required=True)
    p_ver.add_argument("--before-snap", required=True)
    p_ver.add_argument("--recovered-snap", required=True)
    p_ver.add_argument("--before-applied", required=True)
    p_ver.add_argument("--out", required=True)
    p_ver.add_argument("--random-seed", type=int, default=RANDOM_SEED)
    p_ver.add_argument("--random-reads", type=int, default=RANDOM_READS)

    p_mat = sub.add_parser("matrix", help="run the full injected campaign as subprocesses")
    p_mat.add_argument("--work-root", default=None)
    p_mat.add_argument("--only", nargs="*", default=None, help="run only named cases")

    return parser


def main(argv: Optional[list[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "init":
        info = cmd_init(args.dir, blocks=args.blocks, seed=args.seed)
        print(f"[init] volume at {args.dir}: {info['blocks']} blocks, "
              f"{info['groups']} stripe groups, seed={info['seed']}")
        return 0

    if args.command == "plan":
        path = cmd_plan(args.dir, out_path=args.path, seed=args.seed)
        print(f"[plan] wrote plan to {path}")
        return 0

    if args.command == "worker":
        fault = _fault_from_args(args)
        events = run_worker(args.dir, args.plan, args.strategy, fault=fault)
        print(f"[worker] strategy={args.strategy} applied={events['applied_writes']} "
              f"stripes={len(events['stripes'])} duration={events.get('duration_ms')}ms")
        if fault.short_events:
            print(f"[worker] injected short writes: {len(fault.short_events)}")
        return 0

    if args.command == "snapshot":
        snap = build_snapshot(args.dir, args.out, applied_copy=args.applied_copy)
        print(f"[snapshot] {len(snap['blocks'])} blocks -> {args.out} "
              f"sha256={snap['sha256_image'][:16]}...")
        return 0

    if args.command == "recover":
        fault = _fault_from_args(args)
        result = run_recovery(args.dir, args.strategy, fault=fault)
        s = result["summary"]
        print(f"[recover] resumed_freeze={s['resumed_freeze']} "
              f"resumed_dualwrite={s['resumed_dualwrite']} migrated={s['migrated']} "
              f"reclaimed={s['reclaimed']} already_committed={len(s['already_committed'])}")
        return 0

    if args.command == "apply-plan":
        info = apply_remaining_plan(args.dir, args.plan)
        print(f"[apply-plan] newly applied {info['newly_applied']}/{info['total_plan']} ops")
        return 0

    if args.command == "verify":
        report = verify_recovery(
            args.dir, args.plan, args.before_snap, args.recovered_snap,
            args.before_applied, args.out, random_seed=args.random_seed,
            random_reads=args.random_reads)
        c = report["checks"]
        print(f"[verify] ok={report['ok']}")
        print(f"  CRC before==journal: {c['before_crc_matches_applied_journal']}")
        print(f"  CRC recovered==before: {c['recovered_crc_matches_before']}")
        print(f"  CRC final==plan:      {c['final_crc_matches_plan_image']}")
        print(f"  LBA markers: before={c['before_lba_markers_ok']} "
              f"recovered={c['recovered_lba_markers_ok']}")
        print(f"  random reads: {c['random_reads_passed']}/{c['random_reads_total']}")
        print(f"  mapping transitions: {c['mapping_transitions']}")
        if report["errors"]:
            for e in report["errors"][:10]:
                print(f"  ERROR: {e}", file=sys.stderr)
        print(f"  report: {args.out}")
        return 0 if report["ok"] else 1

    if args.command == "matrix":
        report = run_matrix(work_root=args.work_root, only=args.only)
        print(f"\n[matrix] {report['passed']}/{report['total']} cases passed")
        for r in report["results"]:
            mark = "PASS" if r["ok"] else "FAIL"
            extra = "" if r["ok"] else f" :: {r.get('error', '')[:200]}"
            print(f"  [{mark}] {r['name']} ({r.get('duration_s')}s){extra}")
        print(f"[matrix] report: verification-report.json / verification-report.md")
        return 0 if report["failed"] == 0 else 1

    parser.error(f"unknown command {args.command}")
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
