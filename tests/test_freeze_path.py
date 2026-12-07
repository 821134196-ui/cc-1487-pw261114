"""Freeze-single-stripe path: gate, consistent copy, switch, reclaim, recovery."""

import os
import tempfile
import unittest

from stripe_migration.constants import BLOCK_BYTES
from stripe_migration.content import gen_block
from stripe_migration.fault import CrashSpec, FaultInjector, SimulatedCrash, ShortWriteRule
from stripe_migration.harness import SHORT_RULES, apply_remaining_plan, run_worker
from stripe_migration.iolayer import read_jsonl
from stripe_migration.mappings import Geometry
from stripe_migration.volume import StripeFrozenError, Volume
from stripe_migration.workload import WriteOp, build_plan, expected_image_from_ops, save_plan

SHORT_FAULT = FaultInjector(
    short_writes={tag: ShortWriteRule.from_dict(rule) for tag, rule in SHORT_RULES.items()})


def fresh_env(blocks=32, seed=1487):
    tmp = tempfile.mkdtemp(prefix="smig-freeze-")
    directory = os.path.join(tmp, "vol")
    geo = Geometry(blocks=blocks, seed=seed)
    Volume.initialize(directory, geo).close()
    plan = build_plan(geo, seed)
    plan_path = os.path.join(tmp, "plan.json")
    save_plan(plan, plan_path)
    return tmp, directory, geo, plan, plan_path


def expected_from_applied(directory, geo):
    records = read_jsonl(os.path.join(directory, "workload", "applied.log"))
    ops = [WriteOp.from_dict(r) for r in records]
    return expected_image_from_ops(geo.blocks, geo.seed, ops, geo.block_bytes)


class TestFreezePath(unittest.TestCase):
    def test_full_freeze_migration_matches_golden_and_reclaims(self):
        _tmp, directory, geo, plan, _plan_path = fresh_env()
        # All workload writes first (plain v1 path), then migrate everything.
        vol = Volume.open(directory)
        try:
            for op in plan:
                vol.write(op.offset, op.data)
            summary = vol.recover(complete=True, strategy="freeze")
            self.assertEqual(set(summary["migrated"]), set(range(geo.group_count)))
            self.assertTrue(all(vol.state.stripes[g].committed for g in range(geo.group_count)))
            self.assertTrue(all(vol.state.stripes[g].reclaimed for g in range(geo.group_count)))
            for g in range(geo.group_count):
                self.assertFalse(os.path.exists(vol.m1.stripe_abs_path(g)))
                # v2 column files exist and hold data.
            for col in range(geo.v2_columns):
                self.assertTrue(os.path.exists(vol.m2.column_abs_path(col)))
            report = vol.space_report()
            self.assertEqual(report["reclaimed_bytes_accounted"], geo.volume_bytes)
            expected = expected_image_from_ops(geo.blocks, geo.seed, plan, geo.block_bytes)
            for lba in range(geo.blocks):
                self.assertEqual(
                    vol.read_block(lba),
                    bytes(expected[lba * BLOCK_BYTES:(lba + 1) * BLOCK_BYTES]),
                    msg=f"block {lba} mismatch after freeze migration")
                self.assertEqual(vol.route_block(lba).layout, 2)
        finally:
            vol.close()

    def test_freeze_gate_rejects_writes_while_frozen(self):
        _tmp, directory, geo, _plan, _pp = fresh_env()
        vol = Volume.open(directory)
        try:
            vol.begin_freeze(g=0)
            rec = vol.state.stripes[0]
            self.assertEqual(rec.phase, "freeze_copy")
            self.assertFalse(rec.committed)
            with self.assertRaises(StripeFrozenError):
                vol.write(0, gen_block(0, seq=99, seed=geo.seed))
            # Finish the frozen stripe; the rejected write is retried by the
            # client after the gate opens and now lands on v2.
            vol.copy_stripe(0)
            vol.verify_copy(0)
            vol.commit_freeze(0)
            vol.reclaim(0)
            payload = gen_block(0, seq=100, seed=geo.seed)
            vol.write(0, payload)
            self.assertEqual(vol.route_block(0).layout, 2)
            self.assertEqual(vol.read_block(0), payload)
            # Other stripes (LBA 8 = start of stripe 1) still route v1.
            self.assertEqual(vol.route_block(geo.group_blocks).layout, 1)
        finally:
            vol.close()

    def test_crash_half_copy_then_recover_resumes_single_stripe(self):
        _tmp, directory, geo, plan, _pp = fresh_env()
        vol = Volume.open(directory)
        try:
            # Write a distinctive image into stripe 1 and a couple of others.
            vol.write(geo.group_blocks * 1 * BLOCK_BYTES,
                      gen_block(geo.group_blocks, seq=5, seed=geo.seed))
            vol.begin_freeze(g=1)
            vol.copy_stripe(g=1, target_blocks=3)  # half-moved (3/8)
            rec = vol.state.stripes[1]
            self.assertEqual(rec.copy_blocks, 3)
            self.assertFalse(rec.committed)
            # The half-copied new stripe must NOT be the read route.
            self.assertEqual(vol.route_block(geo.group_blocks).layout, 1)
        finally:
            vol.close()

        # Reopen exactly like a restarted process and recover only pending work.
        vol2 = Volume.open(directory, fault=SHORT_FAULT)
        try:
            summary = vol2.recover(complete=False, strategy="freeze")
            self.assertEqual(summary["resumed_freeze"], [1])
            self.assertTrue(vol2.state.stripes[1].committed)
            self.assertTrue(vol2.state.stripes[1].reclaimed)
            self.assertEqual(
                vol2.read_block(geo.group_blocks),
                gen_block(geo.group_blocks, seq=5, seed=geo.seed))
            # Untouched stripes remain v1 after complete=False.
            self.assertEqual(vol2.route_block(0).layout, 1)
        finally:
            vol2.close()

        # Full completion migrates the rest and converges all content.
        vol3 = Volume.open(directory, fault=SHORT_FAULT)
        try:
            vol3.recover(complete=True, strategy="freeze")
            self.assertTrue(all(r.committed and r.reclaimed for r in vol3.state.stripes.values()))
        finally:
            vol3.close()

    def test_worker_crash_points_then_subprocess_style_recovery_in_process(self):
        """Drive run_worker with non-exit crashes at every freeze boundary."""
        points = [
            ("after_meta_begin", None),
            ("after_copy_block", 4),
            ("after_copy_verify", None),
            ("after_commit", None),
            ("after_unlink", None),
        ]
        for point, block in points:
            with self.subTest(point=point):
                tmp, directory, geo, plan, plan_path = fresh_env()
                fault = FaultInjector(
                    crash=CrashSpec(point=point, stripe=2, block=block),
                    exit_on_crash=False,
                    short_writes={k: ShortWriteRule.from_dict(v) for k, v in SHORT_RULES.items()})
                with self.assertRaises(SimulatedCrash):
                    run_worker(directory, plan_path, "freeze", fault=fault)
                # Recovery (with short-write injection) finishes the campaign.
                rec_fault = FaultInjector(
                    short_writes={k: ShortWriteRule.from_dict(v) for k, v in SHORT_RULES.items()})
                vol = Volume.open(directory, fault=rec_fault)
                try:
                    vol.recover(complete=True, strategy="freeze")
                finally:
                    vol.close()
                info = apply_remaining_plan(directory, plan_path)
                self.assertEqual(info["total_plan"], len(plan))
                applied_seqs = {int(r["seq"]) for r in read_jsonl(
                    os.path.join(directory, "workload", "applied.log"))}
                self.assertEqual(applied_seqs, {op.seq for op in plan})
                expected = expected_from_applied(directory, geo)
                vol = Volume.open(directory)
                try:
                    for lba in range(geo.blocks):
                        self.assertEqual(
                            vol.read_block(lba),
                            bytes(expected[lba * BLOCK_BYTES:(lba + 1) * BLOCK_BYTES]),
                            msg=f"[{point}] block {lba}")
                        self.assertEqual(vol.route_block(lba).layout, 2, msg=f"[{point}] route")
                    self.assertTrue(all(r.committed and r.reclaimed
                                        for r in vol.state.stripes.values()))
                finally:
                    vol.close()


if __name__ == "__main__":
    unittest.main()
