"""Tests for the replication log framing/recovery and atomic metadata store."""

import json
import os
import tempfile
import unittest

from stripe_migration.fault import FaultInjector, ShortWriteRule
from stripe_migration.iolayer import atomic_write_json
from stripe_migration.metastore import MetaStore
from stripe_migration.mappings import Geometry
from stripe_migration.replog import ReplicationLog, build_frame, parse_frame


class TestReplicationLog(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="smig-log-")

    def test_append_scan_sequence_and_filters(self):
        log = ReplicationLog(self.tmp).open()
        try:
            s1 = log.append(stripe=0, lba=0, data=b"A" * 4096)
            s2 = log.append(stripe=1, lba=9, data=b"B" * 4096)
            s3 = log.append(stripe=0, lba=1, data=b"C" * 4096)
            self.assertEqual((s1, s2, s3), (1, 2, 3))
            self.assertEqual(log.tail_seq(), 3)
            self.assertEqual([r.seq for r in log.records()], [1, 2, 3])
            self.assertEqual([r.lba for r in log.records(stripe=0)], [0, 1])
            self.assertEqual([r.seq for r in log.records(stripe=0, after=1)], [3])
            # Watermark semantics: seq > after. Stripe 1's seq=2 is a delta
            # above w0=1; with after=2 there are no more records.
            self.assertEqual([r.seq for r in log.records(stripe=1, after=1)], [2])
            self.assertEqual(log.records(stripe=1, after=2), [])
        finally:
            log.close()

        # Reopen: records survive and sequence continues.
        log2 = ReplicationLog(self.tmp).open()
        try:
            self.assertEqual([r.seq for r in log2.records()], [1, 2, 3])
            s4 = log2.append(stripe=0, lba=2, data=b"D" * 4096)
            self.assertEqual(s4, 4)
        finally:
            log2.close()

    def test_torn_tail_is_tolerated_and_truncated(self):
        log = ReplicationLog(self.tmp).open()
        log.append(stripe=0, lba=0, data=b"x" * 64)
        log.close()

        path = os.path.join(self.tmp, "replog", "replication.log")
        with open(path, "ab") as fh:
            fh.write(b"RLG1" + b"\x00" * 37)  # partial/garbage tail
            fh.flush()
            os.fsync(fh.fileno())

        log2 = ReplicationLog(self.tmp).open()
        try:
            recs = log2.scan()
            self.assertEqual(len(recs), 1)  # good frame survives
            truncated = log2.truncate_torn_tail()
            self.assertTrue(truncated)
            self.assertEqual(os.path.getsize(path), recs[0].file_offset +
                             len(build_frame(1, 0, 0, b"x" * 64)))
            # Appends after truncation produce a contiguous valid log.
            seq = log2.append(stripe=0, lba=1, data=b"y" * 32)
            self.assertEqual(seq, 2)
        finally:
            log2.close()

        log3 = ReplicationLog(self.tmp).open()
        try:
            self.assertEqual([r.seq for r in log3.records()], [1, 2])
        finally:
            log3.close()

    def test_corrupt_crc_frame_rejected(self):
        frame = bytearray(build_frame(1, 0, 0, b"payload"))
        frame[-1] ^= 0xFF  # corrupt CRC byte
        parsed = parse_frame(bytes(frame), 0)
        self.assertIsNone(parsed)


class TestShortWrites(unittest.TestCase):
    def test_pwrite_all_completes_under_forced_short_writes(self):
        from stripe_migration.iolayer import pwrite_all
        d = tempfile.mkdtemp(prefix="smig-short-")
        path = os.path.join(d, "f.dat")
        # Force every write iteration to a 7-byte chunk.
        fault = FaultInjector(short_writes={"data": ShortWriteRule(every=1, length=7)})
        fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_TRUNC, 0o644)
        payload = bytes((i * 37 + 11) & 0xFF for i in range(1000))
        try:
            n = pwrite_all(fd, payload, 0, fault=fault, tag="data")
            os.fsync(fd)
            self.assertEqual(n, len(payload))
        finally:
            os.close(fd)
        with open(path, "rb") as fh:
            self.assertEqual(fh.read(), payload)
        self.assertGreaterEqual(len(fault.short_events), 1000 // 7 - 1)

    def test_atomic_json_survives_meta_short_writes(self):
        d = tempfile.mkdtemp(prefix="smig-meta-")
        fault = FaultInjector(short_writes={"meta": ShortWriteRule(every=1, length=13)})
        for i in range(5):
            p = os.path.join(d, "state.json")
            atomic_write_json(p, {"i": i, "pad": "x" * 500}, fault=fault)
            with open(p, encoding="utf-8") as fh:
                self.assertEqual(json.load(fh)["i"], i)


class TestMetaStore(unittest.TestCase):
    def test_initialize_save_load_and_seq(self):
        d = tempfile.mkdtemp(prefix="smig-meta-store-")
        store = MetaStore(d)
        geo = Geometry(blocks=16, seed=7)
        state = store.initialize(geo)
        self.assertEqual(len(state.stripes), 2)
        seq1 = store.save()
        seq2 = store.save()
        self.assertEqual((seq1, seq2), (2, 3))  # initialize already saved once -> seq 1
        store2 = MetaStore(d)
        loaded = store2.load()
        self.assertEqual(loaded.meta_seq, 3)
        self.assertEqual(loaded.geometry.blocks, 16)
        self.assertEqual(loaded.stripes[0].phase, "v1")
        self.assertFalse(loaded.stripes[0].committed)


if __name__ == "__main__":
    unittest.main()
