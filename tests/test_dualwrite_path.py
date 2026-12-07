"""Dual-write path: interleaved small writes, log replay, crash recovery."""

import os
import tempfile
import unittest

from stripe_migration.constants import BLOCK_BYTES
from stripe_migration.content import build_base_image, gen_block
from stripe_migration.fault import CrashSpec, FaultInjector, SimulatedCrash, ShortWriteRule
from stripe_migration.harness import SHORT_RULES, apply_remaining_plan, run_worker
from stripe_migration.iolayer import read_jsonl
from stripe_migration.mappings import Geometry
from stripe_migration.volume import Volume
from stripe_migration.workload import (
    WriteOp,
    build_plan,
    expected_image_from_ops,
    save_plan,
)


def short_fault(crash=None, exit_on_crash=True):
    return FaultInjector(
        crash=crash, exit_on_crash=exit_on_crash,
        short_writes={tag: ShortWriteRule.from_dict(rule) for tag, rule in SHORT_RULES.items()})


def fresh_env(blocks=32, seed=1487):
    tmp = tempfile.mkdtemp(prefix="smig-dw-")
    directory = os.path.join(tmp, "vol")
    geo = Geometry(blocks=blocks, seed=seed)
    Volume.initialize(directory, geo).close()
    plan = build_plan(geo, seed)
    plan_path = os.path.join(tmp, "plan.json")
    save_plan(plan, plan_path)
    return tmp, directory, geo, plan, plan_path


def journal_image(directory, geo):
    records = read_jsonl(os.path.join(directory, "workload", "applied.log"))
    ops = [WriteOp.from_dict(r) for r in records]
    return expected_image_from_ops(geo.blocks, geo.seed, ops, geo.block_bytes)


def assert_all_blocks_match(testcase, vol, expected, geo, label=""):
    for lba in range(geo.blocks):
        got = vol.read_block(lba)
        exp = bytes(expected[lba * BLOCK_BYTES:(lba + 1) * BLOCK_BYTES])
        testcase.assertEqual(got, exp, msg=f"{label} block {lba} mismatch")


class TestDualWriteInterleaving(unittest.TestCase):
    def test_mid_migration_writes_are_merged_into_new_mapping(self):
        _tmp, directory, geo, _plan, _pp = fresh_env()
        g = 1
        G = geo.group_blocks
        vol = Volume.open(directory, fault=short_fault())
        try:
            # A pre-migration write to the stripe (plain v1).
            pre_lba = g * G + 1
            pre_img = gen_block(pre_lba, seq=1, seed=geo.seed)
            vol.write(pre_lba * BLOCK_BYTES, pre_img)

            w0 = vol.begin_dualwrite(g).w0
            self.assertEqual(w0, vol.log.tail_seq() - 0)  # w0 == current tail
            # Bulk-copy only the first half of the stripe.
            vol.copy_stripe(g, target_blocks=4)

            # Small-range overwrites while half-moved: some target blocks already
            # copied (b=0, b=2), one targets a not-yet-copied block (b=6), and
            # one is a true sub-block byte write.
            mid0 = gen_block(g * G + 0, seq=10, seed=geo.seed)
            mid2 = gen_block(g * G + 2, seq=11, seed=geo.seed)
            mid6 = gen_block(g * G + 6, seq=12, seed=geo.seed)
            vol.write((g * G + 0) * BLOCK_BYTES, mid0)
            vol.write((g * G + 2) * BLOCK_BYTES, mid2)
            vol.write((g * G + 6) * BLOCK_BYTES, mid6)
            byte_off = (g * G + 3) * BLOCK_BYTES + 100
            vol.write(byte_off, b"HELLO-MIGRATION-LOG")  # 19 bytes, RMW

            # The half-copied new stripe must still NOT be the read route.
            self.assertFalse(vol.state.stripes[g].committed)
            self.assertEqual(vol.route_block(g * G + 0).layout, 1)
            # Old stripe already carries the mid writes.
            self.assertEqual(vol.read_block(g * G + 0), mid0)

            vol.copy_stripe(g)  # finish bulk copy (blocks 4..7)
            vol.verify_copy(g)
            vol.enter_merge(g)
            w1 = vol.finalize_dualwrite(g)
            self.assertGreaterEqual(w1, w0)
            vol.reclaim(g)

            # After switch, reads route v2 and contain every modification.
            self.assertEqual(vol.route_block(g * G + 0).layout, 2)
            self.assertEqual(vol.read_block(g * G + 0), mid0)
            self.assertEqual(vol.read_block(g * G + 2), mid2)
            self.assertEqual(vol.read_block(g * G + 6), mid6)
            patched = vol.read_bytes(byte_off, len(b"HELLO-MIGRATION-LOG"))
            self.assertEqual(patched, b"HELLO-MIGRATION-LOG")
            self.assertFalse(os.path.exists(vol.m1.stripe_abs_path(g)))

            # The log actually recorded the delta records for this stripe.
            recs = vol.log.records(stripe=g, after=w0)
            self.assertGreaterEqual(len(recs), 4)  # 3 full blocks + 1 RMW block
            self.assertTrue(all(r.seq > w0 for r in recs))

            # Complete the remaining stripes and verify the whole volume.
            vol.recover(complete=True, strategy="dualwrite")
        finally:
            vol.close()

        # Build the expected image by replaying the same write sequence onto base.
        expected = build_base_image(geo.blocks, geo.seed)
        expected[pre_lba * BLOCK_BYTES:(pre_lba + 1) * BLOCK_BYTES] = pre_img
        expected[(g * G + 0) * BLOCK_BYTES:(g * G + 1) * BLOCK_BYTES] = mid0
        expected[(g * G + 2) * BLOCK_BYTES:(g * G + 3) * BLOCK_BYTES] = mid2
        expected[(g * G + 6) * BLOCK_BYTES:(g * G + 7) * BLOCK_BYTES] = mid6
        expected[byte_off:byte_off + 19] = b"HELLO-MIGRATION-LOG"
        vol2 = Volume.open(directory)
        try:
            assert_all_blocks_match(self, vol2, expected, geo, label="interleaved")
            self.assertTrue(all(r.committed and r.reclaimed for r in vol2.state.stripes.values()))
        finally:
            vol2.close()

    def test_dualwrite_crash_at_every_boundary_recovers(self):
        points = [
            ("after_meta_begin", None),
            ("after_copy_block", 4),
            ("after_copy_block", 6),  # second copy pass, after mid writes
            ("after_copy_verify", None),
            ("after_replay_record", None),
            ("after_replay_drain", None),
            ("after_commit", None),
            ("after_unlink", None),
        ]
        for point, block in points:
            with self.subTest(point=point, block=block):
                tmp, directory, geo, plan, plan_path = fresh_env()
                fault = short_fault(crash=CrashSpec(point=point, stripe=2, block=block),
                                    exit_on_crash=False)
                with self.assertRaises(SimulatedCrash):
                    run_worker(directory, plan_path, "dualwrite", fault=fault)

                # Recovery itself runs with short-write faults; then finish the
                # plan that the crashed worker did not execute.
                vol = Volume.open(directory, fault=short_fault())
                try:
                    summary = vol.recover(complete=True, strategy="dualwrite")
                    self.assertTrue(
                        summary["resumed_dualwrite"] or summary["migrated"] or
                        summary["already_committed"], msg="recovery made no progress")
                finally:
                    vol.close()
                apply_remaining_plan(directory, plan_path)

                expected = journal_image(directory, geo)
                vol2 = Volume.open(directory)
                try:
                    assert_all_blocks_match(self, vol2, expected, geo,
                                            label=f"{point}:{block}")
                    self.assertTrue(all(r.committed and r.reclaimed
                                        for r in vol2.state.stripes.values()))
                    self.assertTrue(all(vol2.route_block(l).layout == 2
                                        for l in range(geo.blocks)))
                finally:
                    vol2.close()

    def test_repeated_crash_during_recovery_converges(self):
        tmp, directory, geo, plan, plan_path = fresh_env()
        # Worker dies mid replay (stripe-2 deltas durable in the log).
        f1 = short_fault(crash=CrashSpec(point="after_replay_record", stripe=2),
                         exit_on_crash=False)
        with self.assertRaises(SimulatedCrash):
            run_worker(directory, plan_path, "dualwrite", fault=f1)
        # First recovery dies at the same replay boundary again.
        f2 = short_fault(crash=CrashSpec(point="after_replay_record", stripe=2),
                         exit_on_crash=False)
        vol = Volume.open(directory, fault=f2)
        try:
            with self.assertRaises(SimulatedCrash):
                vol.recover(complete=True, strategy="dualwrite")
        finally:
            vol.close()
        # Second recovery (no crash) completes.
        vol3 = Volume.open(directory, fault=short_fault())
        try:
            vol3.recover(complete=True, strategy="dualwrite")
        finally:
            vol3.close()
        apply_remaining_plan(directory, plan_path)
        expected = journal_image(directory, geo)
        vol4 = Volume.open(directory)
        try:
            assert_all_blocks_match(self, vol4, expected, geo, label="double-crash")
        finally:
            vol4.close()


if __name__ == "__main__":
    unittest.main()
