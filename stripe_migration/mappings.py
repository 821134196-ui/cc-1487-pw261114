"""The two stripe mappings over ordinary files.

Both mappings resolve a logical block LBA to a :class:`Route` (relative file
path inside the volume directory, byte offset, stripe group).  The migration
unit is the stripe group ``g = lba // GROUP_BLOCKS``, which is identical in
logical coverage for both layouts.
"""

from __future__ import annotations

import os
from dataclasses import dataclass

from .constants import (
    BLOCK_BYTES,
    GROUP_BLOCKS,
    V1_DIR,
    V2_BLOCKS_PER_COL,
    V2_COLUMNS,
    V2_DIR,
)

LAYOUT_V1 = 1
LAYOUT_V2 = 2


@dataclass(frozen=True)
class Route:
    layout: int
    rel_path: str
    offset: int
    length: int
    stripe: int
    lba: int

    @property
    def identity(self) -> str:
        return f"L{self.layout}:{self.rel_path}:{self.offset}"


class Geometry:
    """Resolved geometry with derived counts."""

    def __init__(self, blocks: int = 64, block_bytes: int = BLOCK_BYTES,
                 group_blocks: int = GROUP_BLOCKS,
                 v2_columns: int = V2_COLUMNS,
                 v2_blocks_per_col: int = V2_BLOCKS_PER_COL,
                 seed: int = 1487):
        if blocks % group_blocks != 0:
            raise ValueError(f"blocks={blocks} must be a multiple of group_blocks={group_blocks}")
        if v2_columns * v2_blocks_per_col != group_blocks:
            raise ValueError("v2_columns * v2_blocks_per_col must equal group_blocks")
        self.blocks = blocks
        self.block_bytes = block_bytes
        self.group_blocks = group_blocks
        self.v2_columns = v2_columns
        self.v2_blocks_per_col = v2_blocks_per_col
        self.seed = seed

    @property
    def group_count(self) -> int:
        return self.blocks // self.group_blocks

    @property
    def volume_bytes(self) -> int:
        return self.blocks * self.block_bytes

    def to_dict(self) -> dict:
        return {
            "blocks": self.blocks,
            "block_bytes": self.block_bytes,
            "group_blocks": self.group_blocks,
            "v2_columns": self.v2_columns,
            "v2_blocks_per_col": self.v2_blocks_per_col,
            "seed": self.seed,
        }

    @classmethod
    def from_dict(cls, d: dict) -> "Geometry":
        return cls(
            blocks=int(d["blocks"]),
            block_bytes=int(d.get("block_bytes", BLOCK_BYTES)),
            group_blocks=int(d.get("group_blocks", GROUP_BLOCKS)),
            v2_columns=int(d.get("v2_columns", V2_COLUMNS)),
            v2_blocks_per_col=int(d.get("v2_blocks_per_col", V2_BLOCKS_PER_COL)),
            seed=int(d.get("seed", 1487)),
        )


class MappingV1:
    """Old layout: one ordinary file per stripe group, blocks contiguous."""

    layout = LAYOUT_V1
    name = "v1-single-file-per-stripe"

    def __init__(self, root: str, geo: Geometry):
        self.root = root
        self.geo = geo

    def stripe_rel_path(self, g: int) -> str:
        return os.path.join(V1_DIR, f"stripe-{g:04d}.dat")

    def stripe_abs_path(self, g: int) -> str:
        return os.path.join(self.root, self.stripe_rel_path(g))

    def resolve_block(self, lba: int) -> Route:
        g = lba // self.geo.group_blocks
        u = lba % self.geo.group_blocks
        return Route(
            layout=LAYOUT_V1,
            rel_path=self.stripe_rel_path(g),
            offset=u * self.geo.block_bytes,
            length=self.geo.block_bytes,
            stripe=g,
            lba=lba,
        )

    def stripe_lbas(self, g: int) -> range:
        return range(g * self.geo.group_blocks, (g + 1) * self.geo.group_blocks)


class MappingV2:
    """New layout: group interleaved across ``v2_columns`` column files."""

    layout = LAYOUT_V2
    name = "v2-interleaved-columns"

    def __init__(self, root: str, geo: Geometry):
        self.root = root
        self.geo = geo

    def column_rel_path(self, col: int) -> str:
        return os.path.join(V2_DIR, f"col-{col}.dat")

    def column_abs_path(self, col: int) -> str:
        return os.path.join(self.root, self.column_rel_path(col))

    def resolve_block(self, lba: int) -> Route:
        g = lba // self.geo.group_blocks
        u = lba % self.geo.group_blocks
        k = self.geo.v2_blocks_per_col
        col = u // k
        in_col = u % k
        offset = (g * k + in_col) * self.geo.block_bytes
        return Route(
            layout=LAYOUT_V2,
            rel_path=self.column_rel_path(col),
            offset=offset,
            length=self.geo.block_bytes,
            stripe=g,
            lba=lba,
        )

    def stripe_lbas(self, g: int) -> range:
        return range(g * self.geo.group_blocks, (g + 1) * self.geo.group_blocks)


def route_to_abs(root: str, route: Route) -> str:
    return os.path.join(root, route.rel_path)
