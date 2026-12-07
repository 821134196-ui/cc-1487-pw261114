"""True process-exit end-to-end test through the matrix runner.

This spawns the CLI as fresh subprocesses: the worker calls os._exit(137) at
the half-copy boundary, a snapshot observes the crashed mixed-routing state, a
recovery process finishes migration, the remaining plan is applied, and the
verifier runs 256 seeded random reads plus before/after checksum comparisons.
"""

import tempfile
import unittest

from stripe_migration.harness import case_definitions, run_case


class TestSubprocessCrashE2E(unittest.TestCase):
    def test_dualwrite_halfcopy_real_process_exit_and_verify(self):
        case = next(c for c in case_definitions() if c["name"] == "dualwrite-halfcopy")
        root = tempfile.mkdtemp(prefix="smig-ut-e2e-")
        result = run_case(case, work_root=root)
        self.assertTrue(result["ok"], msg=result.get("error", "case failed"))
        self.assertEqual(result["worker_rc"], 137, "worker must hard-exit with 137")
        report = result["verify_report"]
        checks = report["checks"]
        self.assertTrue(checks["before_crc_matches_applied_journal"])
        self.assertTrue(checks["recovered_crc_matches_before"])
        self.assertTrue(checks["final_crc_matches_plan_image"])
        self.assertTrue(checks["random_reads_all_ok"])
        self.assertEqual(checks["random_reads_passed"], checks["random_reads_total"])
        self.assertEqual(checks["final_route_layouts"], {"2": 64})
        # The crashed stripe (g=2) was observed on v1 before recovery; the two
        # earlier stripes were already committed on v2.
        transitions = checks["mapping_transitions"]
        self.assertIn("1->2->2", transitions)
        self.assertIn("2->2->2", transitions)

    def test_freeze_halfcopy_real_process_exit_and_verify(self):
        case = next(c for c in case_definitions() if c["name"] == "freeze-halfcopy")
        root = tempfile.mkdtemp(prefix="smig-ut-e2e-freeze-")
        result = run_case(case, work_root=root)
        self.assertTrue(result["ok"], msg=result.get("error", "case failed"))
        self.assertEqual(result["worker_rc"], 137)
        self.assertTrue(result["verify_report"]["checks"]["random_reads_all_ok"])


if __name__ == "__main__":
    unittest.main()
