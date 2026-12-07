"""Stripe migration over ordinary files.

This package implements two stripe mappings (layout v1: one ordinary file per
logical stripe with contiguous slots; layout v2: the same logical stripe group
interleaved across several column files), a per-stripe migration state machine
with atomic metadata commit, a replication (write-ahead) log, read routing,
original-location reclamation, and two comparable migration paths:

* ``freeze``  - freeze a single stripe (write gate), copy a consistent image,
                atomically switch routing, reclaim the old file;
* ``dualwrite`` - keep serving small-range writes to the old stripe while
                recording them in the replication log, bulk-copy, replay the
                log deltas into the new mapping, atomically switch, reclaim.

Everything is built on the Python standard library and ordinary regular files.
"""

from .constants import (
    BLOCK_BYTES,
    CRASH_EXIT_CODE,
    DEFAULT_BLOCKS,
    DEFAULT_SEED,
    GROUP_BLOCKS,
    V2_BLOCKS_PER_COL,
    V2_COLUMNS,
)
from .fault import FaultInjector, SimulatedCrash
from .volume import StripeFrozenError, Volume

__all__ = [
    "BLOCK_BYTES",
    "CRASH_EXIT_CODE",
    "DEFAULT_BLOCKS",
    "DEFAULT_SEED",
    "GROUP_BLOCKS",
    "V2_BLOCKS_PER_COL",
    "V2_COLUMNS",
    "FaultInjector",
    "SimulatedCrash",
    "StripeFrozenError",
    "Volume",
]

__version__ = "1.0.0"
