"""Comparable paths: freeze vs brief dual-write converge to identical content.

Both strategies run the *same* deterministic plan on separate fresh volumes
(clean runs, no crash).  The final logical images (SHA-256 per block stream)
must be byte-identical and equal to the golden plan image; the two paths differ
in their synchronization accounting (freeze window vs replication-log delta
records), which the events journal records.
"""

import hashlib
import json
import os
import tempfile
import unittest

from stripe_migration.constants import BLOCK_BYTES
from stripe_migration.harness import run_worker
from stripe_migration.mappings import Geometry
from stripe_migration.volume import Volume
from stripe_migration.workload import build_plan, expected_image_from_ops, save_plan


def _run_strategy(strategy: str) -> dict:
    tmp = tempfile.mkdtemp(prefix=f"smig-compare-{strategy}-")
    directory = os.path.join(tmp, "vol")
    geo = Geometry(blocks=32, seed=1487)
    Volume.initialize(directory, geo).close()
    plan = build_plan(geo, geo.seed)
    plan_path = os.path.join(tmp, "plan.json")
    save_plan(plan, plan_path)
    events = run_worker(directory, plan_path, strategy)

    vol = Volume.open(directory)
    try:
        image = bytearray()
        routes = set()
        for lba in range(geo.blocks):
            image.extend(vol.read_block(lba))
            routes.add(vol.route_block(lba).layout)
        fingerprint = hashlib.sha256(bytes(image)).hexdigest()
        all_v2 = routes == {2}
        all_reclaimed = all(r.reclaimed for r in vol.state.stripes.values())
    finally:
        vol.close()

    golden = expected_image_from_ops(geo.blocks, geo.seed, plan, geo.block_bytes)
    events_path = os.path.join(directory, "events", "worker-events.json")
    with open(events_path, encoding="utf-8") as fh:
        events_doc = json.load(fh)
    return {
        "strategy": strategy,
        "fingerprint": fingerprint,
        "golden": hashlib.sha256(bytes(golden)).hexdigest(),
        "matches_golden": bytes(image) == bytes(golden),
        "all_v2": all_v2,
        "all_reclaimed": all_reclaimed,
        "events": events_doc,
        "log_records_total": sum(s.get("log_records_for_stripe", 0)
                                 for s in events_doc["stripes"]),
        "freeze_windows_ms": [s.get("freeze_window_ms") for s in events_doc["stripes"]
                              if "freeze_window_ms" in s],
        "migration_ms": [s.get("migration_ms") for s in events_doc["stripes"]
                        if "migration_ms" in s],
    }


class TestComparablePaths(unittest.TestCase):
    def test_freeze_and_dualwrite_produce_identical_logical_image(self):
        freeze = _run_strategy("freeze")
        dual = _run_strategy("dualwrite")
        self.assertTrue(freeze["matches_golden"], "freeze image != golden plan")
        self.assertTrue(dual["matches_golden"], "dualwrite image != golden plan")
        self.assertEqual(freeze["fingerprint"], dual["fingerprint"])
        self.assertEqual(freeze["fingerprint"], freeze["golden"])
        self.assertTrue(freeze["all_v2"] and freeze["all_reclaimed"])
        self.assertTrue(dual["all_v2"] and dual["all_reclaimed"])
        # The dual-write path really used the replication log for deltas.
        self.assertGreater(dual["log_records_total"], 0)
        # The freeze path recorded per-stripe frozen windows and no log stats.
        self.assertEqual(len(freeze["freeze_windows_ms"]), 4)  # 4 stripe groups
        self.assertTrue(all(w is not None and w >= 0 for w in freeze["freeze_windows_ms"]))
        self.assertEqual(freeze["log_records_total"], 0)
        # Both paths migrated every stripe exactly once.
        self.assertEqual(len(freeze["events"]["stripes"]), 4)
        self.assertEqual(len(dual["events"]["stripes"]), 4)


if __name__ == "__main__":
    unittest.main()
