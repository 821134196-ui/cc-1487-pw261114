"""Geometry and on-disk layout constants.

The logical volume is a byte array of ``blocks * BLOCK_BYTES`` bytes.  Both
mappings describe the *same* logical address space and use the same migration
unit: a logical stripe group of ``GROUP_BLOCKS`` blocks.

Layout v1 (old mapping)
-----------------------
One ordinary file per stripe group::

    layout-v1/stripe-<g:04d>.dat
        block LBA ``g*GROUP_BLOCKS + u`` lives at byte offset ``u*BLOCK_BYTES``

Layout v2 (new mapping)
-----------------------
The same group is interleaved across ``V2_COLUMNS`` column files, each column
holding ``V2_BLOCKS_PER_COL`` blocks of the group::

    layout-v2/col-<col>.dat
        u = LBA % GROUP_BLOCKS
        col   = u // V2_BLOCKS_PER_COL
        incol = u % V2_BLOCKS_PER_COL
        offset = (g * V2_BLOCKS_PER_COL + incol) * BLOCK_BYTES

The invariant ``V2_COLUMNS * V2_BLOCKS_PER_COL == GROUP_BLOCKS`` is enforced.
"""

BLOCK_BYTES = 4096

# Default volume: 64 logical blocks = 8 stripe groups of 8 blocks = 256 KiB.
DEFAULT_BLOCKS = 64
GROUP_BLOCKS = 8

# Layout v2 striping geometry.
V2_COLUMNS = 4
V2_BLOCKS_PER_COL = GROUP_BLOCKS // V2_COLUMNS  # 2 blocks per column per group

DEFAULT_SEED = 1487

# Exit code used by the injected hard-process-exit crashes (128 + SIGKILL).
CRASH_EXIT_CODE = 137

# Content marker placed at the start of every workload block so that a routed
# read can prove it landed at the right logical address (the header region is
# never touched by the generated small byte-range writes).
BLOCK_MAGIC = b"SMIGSTRP"  # exactly 8 bytes
HEADER_LEN = 32

# Directory / file names inside a volume directory.
META_DIR = "meta"
META_FILE = "state.json"
META_TMP = "state.tmp"
LOCK_FILE = "volume.lock"
V1_DIR = "layout-v1"
V2_DIR = "layout-v2"
LOG_DIR = "replog"
LOG_FILE = "replication.log"
WORKLOAD_DIR = "workload"
APPLIED_LOG = "applied.log"
SNAPSHOT_DIR = "snapshots"
EVENTS_FILE = "worker-events.json"

# Migration phase names stored in meta/state.json (durably).
PHASE_V1 = "v1"                    # old mapping authoritative, not migrating
PHASE_FREEZE_COPY = "freeze_copy"  # freeze path: gate closed, copying
PHASE_DW_COPY = "dw_copy"          # dual-write path: bulk copy in progress
PHASE_MERGE = "merge"              # dual-write path: log replay / drain
PHASE_V2 = "v2"                    # new mapping committed and authoritative
PHASE_RECLAIMING = "reclaiming"    # switch committed, old location being freed

STRATEGY_FREEZE = "freeze"
STRATEGY_DUALWRITE = "dualwrite"
