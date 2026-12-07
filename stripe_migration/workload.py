"""Deterministic write workload and plan handling.

A plan is a JSON list of write operations.  Each op is self-contained (payload
as hex) so worker, recovery-adjacent ``apply-plan`` and the verifier all reason
about the same bytes::

    {"seq": 1, "offset": 12345, "data_hex": "...", "kind": "bytes",
     "target_stripe": 2, "timing": "pre|mid|post"}

Timing is a choreography hint for the migration worker:

* ``pre``  - issued before that stripe's migration begins;
* ``mid``  - issued by the dual-write path after the first half of the bulk
             copy (these writes land in the old stripe + replication log and
             are folded into the new stripe by replay); for the freeze path
             they are issued only after the switch (the frozen gate rejects
             writes while the stripe is frozen);
* ``post`` - issued after the stripe is committed and reclaimed (routed v2).

Ops for one stripe are generated/ordered by increasing seq, so executing the
stripe-major choreography preserves per-address write order; the verifier
nevertheless uses the actual applied journal as the ground truth.
"""

from __future__ import annotations

import json
import os
import random
from dataclasses import dataclass

from .constants import BLOCK_BYTES, HEADER_LEN
from .content import apply_op_to_image, build_base_image, gen_block, random_byte_payload
from .mappings import Geometry

TIMING_PRE = "pre"
TIMING_MID = "mid"
TIMING_POST = "post"

# Per-stripe composition: 2 pre, 1 mid, 3 post = 6 writes per stripe.
PRE_PER_STRIPE = 2
MID_PER_STRIPE = 1
POST_PER_STRIPE = 3


@dataclass
class WriteOp:
    seq: int
    offset: int
    data: bytes
    kind: str
    target_stripe: int
    timing: str

    def to_dict(self) -> dict:
        return {
            "seq": self.seq,
            "offset": self.offset,
            "data_hex": self.data.hex(),
            "kind": self.kind,
            "target_stripe": self.target_stripe,
            "timing": self.timing,
        }

    @classmethod
    def from_dict(cls, d: dict) -> "WriteOp":
        return cls(
            seq=int(d["seq"]),
            offset=int(d["offset"]),
            data=bytes.fromhex(d["data_hex"]),
            kind=str(d["kind"]),
            target_stripe=int(d["target_stripe"]),
            timing=str(d.get("timing", TIMING_POST)),
        )


def _target_stripe_for_offset(offset: int, geo: Geometry) -> int:
    lba = offset // geo.block_bytes
    return lba // geo.group_blocks


def build_plan(geo: Geometry, seed: int,
               pre: int = PRE_PER_STRIPE, mid: int = MID_PER_STRIPE,
               post: int = POST_PER_STRIPE, rng_seed: int | None = None) -> list[WriteOp]:
    """Generate the deterministic mixed small-range write plan."""
    rng = random.Random(rng_seed if rng_seed is not None else (seed ^ 0x5EED1234))
    ops: list[WriteOp] = []
    seq = 1
    gb = geo.group_blocks * geo.block_bytes

    for g in range(geo.group_count):
        g_base = g * gb
        specs = ([(TIMING_PRE, pre)] if pre else []) + \
                ([(TIMING_MID, mid)] if mid else []) + \
                ([(TIMING_POST, post)] if post else [])
        for timing, count in specs:
            for _ in range(count):
                roll = rng.random()
                if roll < 0.45:
                    # Full-block overwrite of one logical block (4 KiB).
                    u = rng.randrange(geo.group_blocks)
                    lba = g * geo.group_blocks + u
                    data = gen_block(lba, seq, seed, geo.block_bytes)
                    offset = lba * geo.block_bytes
                    kind = "block"
                elif roll < 0.80:
                    # True small byte-range overwrite inside the writable body
                    # region; never touches the 32-byte LBA header or the tail.
                    u = rng.randrange(geo.group_blocks)
                    lba = g * geo.group_blocks + u
                    length = rng.randint(1, 220)
                    max_off = geo.block_bytes - HEADER_LEN - 8 - length
                    in_block = rng.randint(HEADER_LEN, max(HEADER_LEN, max_off))
                    offset = lba * geo.block_bytes + in_block
                    data = random_byte_payload(length, seed, salt=seq * 7919 + g)
                    kind = "bytes"
                else:
                    # Small aligned multi-block range (two full blocks).
                    u = rng.randrange(geo.group_blocks - 1)
                    lba = g * geo.group_blocks + u
                    d0 = gen_block(lba, seq, seed, geo.block_bytes)
                    d1 = gen_block(lba + 1, seq + 100000, seed, geo.block_bytes)
                    data = d0 + d1
                    offset = lba * geo.block_bytes
                    kind = "blocks2"
                ops.append(WriteOp(seq=seq, offset=offset, data=data, kind=kind,
                                  target_stripe=g, timing=timing))
                seq += 1
    return ops


def save_plan(ops: list[WriteOp], path: str) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as fh:
        json.dump([op.to_dict() for op in ops], fh, indent=2)


def load_plan(path: str) -> list[WriteOp]:
    with open(path, "r", encoding="utf-8") as fh:
        return [WriteOp.from_dict(d) for d in json.load(fh)]


def expected_image_from_ops(blocks: int, seed: int, ops: list[WriteOp],
                            block_bytes: int = BLOCK_BYTES) -> bytearray:
    """Golden logical image: deterministic base + writes applied in order."""
    img = build_base_image(blocks, seed, block_bytes)
    for op in ops:
        apply_op_to_image(img, op.offset, op.data)
    return img


def ops_by_stripe(ops: list[WriteOp]) -> dict[int, list[WriteOp]]:
    out: dict[int, list[WriteOp]] = {}
    for op in ops:
        out.setdefault(op.target_stripe, []).append(op)
    for g in out:
        out[g].sort(key=lambda o: o.seq)
    return out
