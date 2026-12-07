"""Tests for the two stripe mappings, content generation and checksum helpers."""

import os
import tempfile
import unittest

from stripe_migration.constants import BLOCK_BYTES, GROUP_BLOCKS
from stripe_migration.content import (
    block_crcs,
    build_base_image,
    gen_block,
    read_block_header,
)
from stripe_migration.iolayer import pwrite_all, pread_all
from stripe_migration.mappings import Geometry, MappingV1, MappingV2


class TestMappings(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="smig-map-")
        self.geo = Geometry(blocks=32)  # 4 groups of 8 blocks

    def test_v1_routing_is_contiguous_per_stripe_file(self):
        m1 = MappingV1(self.tmp, self.geo)
        for lba in range(self.geo.blocks):
            r = m1.resolve_block(lba)
            g = lba // GROUP_BLOCKS
            u = lba % GROUP_BLOCKS
            self.assertEqual(r.layout, 1)
            self.assertEqual(r.stripe, g)
            self.assertEqual(r.rel_path, os.path.join("layout-v1", f"stripe-{g:04d}.dat"))
            self.assertEqual(r.offset, u * BLOCK_BYTES)

    def test_v2_routing_is_interleaved_columns_and_unique(self):
        m2 = MappingV2(self.tmp, self.geo)
        seen = set()
        for lba in range(self.geo.blocks):
            r = m2.resolve_block(lba)
            u = lba % GROUP_BLOCKS
            col = u // self.geo.v2_blocks_per_col
            in_col = u % self.geo.v2_blocks_per_col
            g = lba // GROUP_BLOCKS
            self.assertEqual(r.layout, 2)
            self.assertEqual(r.rel_path, os.path.join("layout-v2", f"col-{col}.dat"))
            self.assertEqual(r.offset, (g * self.geo.v2_blocks_per_col + in_col) * BLOCK_BYTES)
            key = (r.rel_path, r.offset)
            self.assertNotIn(key, seen, f"duplicate v2 extent for lba {lba}")
            seen.add(key)
        self.assertEqual(len(seen), self.geo.blocks)

    def test_both_mappings_cover_every_logical_block_without_overlap(self):
        m1, m2 = MappingV1(self.tmp, self.geo), MappingV2(self.tmp, self.geo)
        v1_extents = {(r.rel_path, r.offset) for r in (m1.resolve_block(l) for l in range(32))}
        v2_extents = {(r.rel_path, r.offset) for r in (m2.resolve_block(l) for l in range(32))}
        self.assertEqual(len(v1_extents), 32)
        self.assertEqual(len(v2_extents), 32)
        # The layouts live in disjoint directories.
        self.assertTrue(all(p.startswith("layout-v1/") for p, _ in v1_extents))
        self.assertTrue(all(p.startswith("layout-v2/") for p, _ in v2_extents))

    def test_file_roundtrip_through_mapping_routes(self):
        m2 = MappingV2(self.tmp, self.geo)
        path = m2.column_abs_path(0)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o644)
        try:
            payload = gen_block(lba=3, seq=7, seed=42)
            r = m2.resolve_block(3)  # g=0,u=3 -> col=1,incol=1 actually; use its route
            pwrite_all(fd, payload, r.offset)
            os.fsync(fd)
            got = pread_all(fd, BLOCK_BYTES, r.offset)
            self.assertEqual(got, payload)
        finally:
            os.close(fd)


class TestContent(unittest.TestCase):
    def test_block_header_carries_lba_and_is_deterministic(self):
        b1 = gen_block(lba=17, seq=3, seed=1487)
        b2 = gen_block(lba=17, seq=3, seed=1487)
        self.assertEqual(b1, b2)
        self.assertEqual(len(b1), BLOCK_BYTES)
        hdr = read_block_header(b1)
        self.assertTrue(hdr["magic_ok"])
        self.assertEqual(hdr["embedded_lba"], 17)
        self.assertEqual(hdr["seq"], 3)
        self.assertEqual(hdr["seed"], 1487)
        # Different sequence changes the body/header.
        self.assertNotEqual(b1, gen_block(lba=17, seq=4, seed=1487))

    def test_base_image_checksums(self):
        img = build_base_image(4, seed=1)
        crcs = block_crcs(bytes(img))
        self.assertEqual(len(crcs), 4)
        self.assertTrue(all(0 <= c <= 0xFFFFFFFF for c in crcs))
        # CRC is stable.
        self.assertEqual(crcs, block_crcs(bytes(img)))


if __name__ == "__main__":
    unittest.main()
