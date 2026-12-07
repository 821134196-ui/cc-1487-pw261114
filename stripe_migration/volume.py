"""The volume: read routing, small-range writes, migration paths, recovery.

Safety invariants implemented here
----------------------------------
1. **Half-moved stripe is never read from the new location.**  Read routing
   consults the durable per-stripe ``committed`` bit; only the atomic metadata
   commit flips it to the v2 mapping.  All COPY/REPLAY states route to the
   intact old stripe.
2. **Writes into an old stripe during dual-write migration are controllably
   merged into the new version.**  Such a block image is first appended to the
   replication log (durable, sequenced, CRC-framed), then written to the old
   mapping.  After the bulk copy, log records with ``seq > w0`` are replayed
   into v2 in order under the stripe lock, and the commit stores ``w1``.
   Replay is full-image and idempotent.
3. **Original location is reclaimed only after the switch is durable.**  The
   old stripe file is unlinked and its directory fsynced; a crash between
   unlink and the reclaimed flag is tolerated on recovery.
4. **Every progress transition is persisted atomically**, so reopening the
   volume after a hard process exit reconstructs exactly which stripes are
   committed, which are mid-migration, and the log watermarks.
"""

from __future__ import annotations

import fcntl
import os
import threading
from typing import Optional

from .constants import (
    BLOCK_BYTES,
    LOCK_FILE,
    PHASE_DW_COPY,
    PHASE_FREEZE_COPY,
    PHASE_MERGE,
    PHASE_RECLAIMING,
    PHASE_V1,
    PHASE_V2,
    STRATEGY_DUALWRITE,
    STRATEGY_FREEZE,
    V1_DIR,
)
from .content import crc32_bytes
from .fault import FaultInjector
from .iolayer import ensure_dir, fsync_dir, pread_all, pwrite_all
from .mappings import Geometry, MappingV1, MappingV2, Route
from .metastore import MetaStore, StripeState, VolumeState
from .replog import ReplicationLog


class StripeFrozenError(RuntimeError):
    """Raised when a write hits a stripe held by the freeze path gate.

    The freeze path keeps the gate closed only for the short copy+switch
    critical section; callers retry after the migration completes and the write
    is then routed to the new mapping.
    """

    def __init__(self, g: int):
        super().__init__(f"stripe {g} is frozen for single-stripe migration; retry later")
        self.stripe = g


class MigrationError(RuntimeError):
    pass


class Volume:
    def __init__(self, root: str, meta: MetaStore, log: ReplicationLog,
                 lock_fd: int, fault: Optional[FaultInjector] = None):
        self.root = root
        self.meta = meta
        self.log = log
        self.lock_fd = lock_fd
        self.fault = fault
        self.m1 = MappingV1(root, meta.state.geometry)  # type: ignore[union-attr]
        self.m2 = MappingV2(root, meta.state.geometry)  # type: ignore[union-attr]
        self._fd_cache: dict[str, int] = {}
        self._fd_lock = threading.Lock()
        self._stripe_locks: dict[int, threading.RLock] = {}
        self._locks_guard = threading.Lock()
        self._closed = False

    # ------------------------------------------------------------------ life
    @classmethod
    def initialize(cls, root: str, geo: Geometry,
                    fault: Optional[FaultInjector] = None) -> "Volume":
        """Create a brand-new volume with the v1 mapping and base content."""
        ensure_dir(root)
        meta = MetaStore(root)
        meta.initialize(geo)
        log = ReplicationLog(root, fault=fault).open()
        lock_fd = os.open(os.path.join(root, LOCK_FILE), os.O_RDWR | os.O_CREAT, 0o644)
        fcntl.flock(lock_fd, fcntl.LOCK_EX)
        vol = cls(root, meta, log, lock_fd, fault=fault)
        from .content import gen_block
        for lba in range(geo.blocks):
            vol.write(lba * geo.block_bytes,
                      gen_block(lba, seq=0, seed=geo.seed, block_bytes=geo.block_bytes))
        return vol

    @classmethod
    def open(cls, root: str, fault: Optional[FaultInjector] = None) -> "Volume":
        """Open an existing volume and scan the log (does not migrate)."""
        meta = MetaStore(root)
        if not meta.exists():
            raise FileNotFoundError(f"no volume metadata under {root}")
        meta.load()
        log = ReplicationLog(root, fault=fault).open()
        lock_fd = os.open(os.path.join(root, LOCK_FILE), os.O_RDWR | os.O_CREAT, 0o644)
        fcntl.flock(lock_fd, fcntl.LOCK_EX)
        return cls(root, meta, log, lock_fd, fault=fault)

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        for fd in list(self._fd_cache.values()):
            try:
                os.close(fd)
            except OSError:
                pass
        self._fd_cache.clear()
        self.log.close()
        try:
            fcntl.flock(self.lock_fd, fcntl.LOCK_UN)
        except OSError:
            pass
        os.close(self.lock_fd)

    def __enter__(self) -> "Volume":
        return self

    def __exit__(self, *exc) -> None:
        self.close()

    # ------------------------------------------------------------ primitives
    @property
    def state(self) -> VolumeState:
        assert self.meta.state is not None
        return self.meta.state

    @property
    def geo(self) -> Geometry:
        return self.state.geometry

    def _stripe_lock(self, g: int) -> threading.RLock:
        with self._locks_guard:
            lock = self._stripe_locks.get(g)
            if lock is None:
                lock = threading.RLock()
                self._stripe_locks[g] = lock
            return lock

    def _fd(self, rel_path: str) -> int:
        with self._fd_lock:
            fd = self._fd_cache.get(rel_path)
            if fd is None:
                abs_path = os.path.join(self.root, rel_path)
                ensure_dir(os.path.dirname(abs_path))
                fd = os.open(abs_path, os.O_RDWR | os.O_CREAT, 0o644)
                self._fd_cache[rel_path] = fd
            return fd

    def _crash(self, point: str, **ctx) -> None:
        if self.fault is not None:
            self.fault.maybe_crash(point, **ctx)

    def _write_route(self, route: Route, image: bytes, tag: str) -> None:
        fd = self._fd(route.rel_path)
        pwrite_all(fd, image, route.offset, fault=self.fault, tag=tag)
        os.fsync(fd)

    # ------------------------------------------------------------- read path
    def route_block(self, lba: int) -> Route:
        """Current authoritative route for one logical block.

        The committed bit is the only thing that selects layout v2; a stripe
        that is half-copied stays on layout v1.
        """
        g = lba // self.geo.group_blocks
        rec = self.state.stripes[g]
        if rec.committed:
            return self.m2.resolve_block(lba)
        return self.m1.resolve_block(lba)

    def read_block(self, lba: int) -> bytes:
        route = self.route_block(lba)
        fd = self._fd(route.rel_path)
        return pread_all(fd, self.geo.block_bytes, route.offset, tag="read")

    def read_bytes(self, offset: int, length: int) -> bytes:
        """Byte-range read across block boundaries via routed block reads."""
        if length < 0:
            raise ValueError("negative read length")
        if offset < 0 or offset + length > self.geo.volume_bytes:
            raise ValueError(f"read [{offset}:{offset + length}] outside volume")
        out = bytearray()
        pos = offset
        remaining = length
        bs = self.geo.block_bytes
        while remaining > 0:
            lba = pos // bs
            in_block = pos % bs
            block = self.read_block(lba)
            take = min(remaining, bs - in_block)
            out.extend(block[in_block:in_block + take])
            pos += take
            remaining -= take
        return bytes(out)

    # ------------------------------------------------------------ write path
    def write(self, offset: int, data: bytes) -> None:
        """Write ``data`` at byte ``offset``; arbitrary alignment/range.

        Boundary blocks are read-modify-written through the routed copy; fully
        covered blocks use the supplied image directly.  Each resulting block
        is persisted through :meth:`_persist_block`.
        """
        if not data:
            return
        bs = self.geo.block_bytes
        if offset < 0 or offset + len(data) > self.geo.volume_bytes:
            raise ValueError(f"write [{offset}:{offset + len(data)}] outside volume")
        first_lba = offset // bs
        last_lba = (offset + len(data) - 1) // bs
        for lba in range(first_lba, last_lba + 1):
            bstart = lba * bs
            abs_lo = max(offset, bstart)
            abs_hi = min(offset + len(data), bstart + bs)
            d_lo = abs_lo - offset
            d_hi = abs_hi - offset
            b_lo = abs_lo - bstart
            b_hi = abs_hi - bstart
            piece = data[d_lo:d_hi]
            if b_lo == 0 and b_hi == bs and len(piece) == bs:
                image = piece
            else:
                current = self.read_block(lba)
                image = bytearray(current)
                image[b_lo:b_hi] = piece
                image = bytes(image)
            self._persist_block(lba, image)

    def _persist_block(self, lba: int, image: bytes) -> None:
        """Persist one full logical block according to its stripe state."""
        bs = self.geo.block_bytes
        if len(image) != bs:
            raise ValueError(f"block image length {len(image)} != {bs}")
        g = lba // self.geo.group_blocks
        rec = self.state.stripes[g]
        with self._stripe_lock(g):
            if rec.committed:
                # Post-switch writes go straight to the new mapping.
                self._write_route(self.m2.resolve_block(lba), image, tag="v2")
                return

            if rec.phase == PHASE_FREEZE_COPY:
                # Freeze gate: the stripe is quiescent for the consistent copy.
                raise StripeFrozenError(g)

            # Uncommitted migration states all keep layout v1 authoritative.
            r1 = self.m1.resolve_block(lba)
            dual_window = (
                rec.strategy == STRATEGY_DUALWRITE
                and rec.phase in (PHASE_DW_COPY, PHASE_MERGE)
            )
            if dual_window:
                # Replication log first (durable delta record), then the old
                # stripe image.  Recovery re-copies old and replays the log, so
                # either ordering crash window is converged.
                self.log.append(g, lba, image)
                self._write_route(r1, image, tag="v1")
            else:
                # Plain v1 write (stripe not yet migrating) or any other
                # pre-migration state.
                self._write_route(r1, image, tag="v1")

    # --------------------------------------------- migration step primitives
    def begin_freeze(self, g: int) -> StripeState:
        rec = self.state.stripes[g]
        if rec.phase != PHASE_V1:
            raise MigrationError(f"freeze begin on stripe {g} in phase {rec.phase}")
        rec.phase = PHASE_FREEZE_COPY
        rec.strategy = STRATEGY_FREEZE
        rec.committed = False
        rec.reclaimed = False
        rec.copy_blocks = 0
        rec.copy_crc = None
        rec.w0 = 0
        rec.w1 = 0
        self.meta.save(fault=self.fault)
        self._crash("after_meta_begin", g=g)
        return rec

    def begin_dualwrite(self, g: int) -> StripeState:
        rec = self.state.stripes[g]
        if rec.phase != PHASE_V1:
            raise MigrationError(f"dualwrite begin on stripe {g} in phase {rec.phase}")
        rec.phase = PHASE_DW_COPY
        rec.strategy = STRATEGY_DUALWRITE
        rec.committed = False
        rec.reclaimed = False
        rec.copy_blocks = 0
        rec.copy_crc = None
        rec.w0 = self.log.tail_seq()  # watermark: deltas are seq > w0
        rec.w1 = 0
        self.meta.save(fault=self.fault)
        self._crash("after_meta_begin", g=g)
        return rec

    def copy_stripe(self, g: int, target_blocks: Optional[int] = None) -> int:
        """Copy blocks [copy_blocks, target_blocks) v1 -> v2, persisting progress."""
        rec = self.state.stripes[g]
        G = self.geo.group_blocks
        end = G if target_blocks is None else min(int(target_blocks), G)
        start = rec.copy_blocks
        if start > end:
            raise MigrationError(f"copy progress {start} > target {end} for stripe {g}")
        bs = self.geo.block_bytes
        for b in range(start, end):
            lba = g * G + b
            r1 = self.m1.resolve_block(lba)
            img = pread_all(self._fd(r1.rel_path), bs, r1.offset, tag="v1-read")
            r2 = self.m2.resolve_block(lba)
            self._write_route(r2, img, tag="v2")
            rec.copy_blocks = b + 1
            rec.copy_crc = crc32_bytes(img, rec.copy_crc or 0)
            self.meta.save(fault=self.fault)
            # Key injection point: after exactly `block` blocks are durably in
            # the new location, the stripe is half-moved and must stay unreadable
            # via v2 (committed is still False).
            self._crash("after_copy_block", g=g, block=b + 1)
        return rec.copy_blocks

    def verify_copy(self, g: int) -> int:
        """Read back the v2 stripe and verify the copied stream CRC."""
        rec = self.state.stripes[g]
        G = self.geo.group_blocks
        bs = self.geo.block_bytes
        crc = 0
        for b in range(G):
            lba = g * G + b
            r2 = self.m2.resolve_block(lba)
            block = pread_all(self._fd(r2.rel_path), bs, r2.offset, tag="v2-read")
            crc = crc32_bytes(block, crc)
        if rec.copy_crc is not None and crc != rec.copy_crc:
            raise MigrationError(
                f"copy verification failed for stripe {g}: crc {crc:08x} != {rec.copy_crc:08x}"
            )
        self._crash("after_copy_verify", g=g)
        return crc

    def enter_merge(self, g: int) -> None:
        rec = self.state.stripes[g]
        rec.phase = PHASE_MERGE
        self.meta.save(fault=self.fault)

    def drain_replay(self, g: int) -> int:
        """Replay all log records for ``g`` with seq > w0 into v2.

        Must be called with the stripe lock held (see :meth:`finalize_dualwrite`
        for the locked entry point).  Loops until no new records appear, so
        writes arriving during drain are also folded.
        """
        rec = self.state.stripes[g]
        applied = rec.w0
        while True:
            pending = self.log.records(stripe=g, after=applied)
            if not pending:
                break
            for rec_log in pending:
                route = self.m2.resolve_block(rec_log.lba)
                self._write_route(route, rec_log.data, tag="v2")
                applied = rec_log.seq
                rec.w1 = applied
                self.meta.save(fault=self.fault)
                self._crash("after_replay_record", g=g, seq=rec_log.seq)
        rec.w1 = applied
        self.meta.save(fault=self.fault)
        self._crash("after_replay_drain", g=g)
        return applied

    def finalize_dualwrite(self, g: int) -> int:
        """Drain the log and atomically commit the v2 mapping under the gate."""
        with self._stripe_lock(g):
            w1 = self.drain_replay(g)
            rec = self.state.stripes[g]
            rec.phase = PHASE_V2
            rec.committed = True
            rec.w1 = w1
            self.meta.save(fault=self.fault)  # atomic switch = linearization point
        self._crash("after_commit", g=g)
        return w1

    def commit_freeze(self, g: int) -> None:
        """Atomically switch a frozen stripe to v2."""
        with self._stripe_lock(g):
            rec = self.state.stripes[g]
            rec.phase = PHASE_V2
            rec.committed = True
            self.meta.save(fault=self.fault)
        self._crash("after_commit", g=g)

    def reclaim(self, g: int) -> None:
        """Remove the old stripe file (original-location reclamation)."""
        rec = self.state.stripes[g]
        rec.phase = PHASE_RECLAIMING
        self.meta.save(fault=self.fault)
        self._crash("after_reclaim_begin", g=g)

        old_rel = self.m1.stripe_rel_path(g)
        old_abs = os.path.join(self.root, old_rel)
        existed = os.path.exists(old_abs)
        try:
            os.unlink(old_abs)
        except FileNotFoundError:
            # Crash between unlink and the reclaimed flag: idempotent retry.
            existed = False
        fsync_dir(os.path.join(self.root, V1_DIR))
        self._crash("after_unlink", g=g)

        if existed:
            # The v1 stripe file holds exactly GROUP_BLOCKS block slots.
            self.state.reclaimed_bytes += self.geo.group_blocks * self.geo.block_bytes
        rec.reclaimed = True
        rec.phase = PHASE_V2
        self.meta.save(fault=self.fault)

    def migrate_stripe(self, strategy: str, g: int) -> None:
        """Run one complete migration path for stripe ``g``."""
        if strategy == STRATEGY_FREEZE:
            self.begin_freeze(g)
            self.copy_stripe(g)
            self.verify_copy(g)
            self.commit_freeze(g)
            self.reclaim(g)
        elif strategy == STRATEGY_DUALWRITE:
            self.begin_dualwrite(g)
            self.copy_stripe(g)
            self.verify_copy(g)
            self.enter_merge(g)
            self.finalize_dualwrite(g)
            self.reclaim(g)
        else:
            raise ValueError(f"unknown migration strategy {strategy!r}")

    # -------------------------------------------------------------- recovery
    def recover(self, complete: bool = True,
                strategy: str = STRATEGY_DUALWRITE) -> dict:
        """Recover after a process exit and optionally finish all stripes.

        Returns a summary of what was done.  Safe to call repeatedly.
        """
        self.log.truncate_torn_tail()
        summary = {"reclaimed": [], "resumed_freeze": [], "resumed_dualwrite": [],
                   "migrated": [], "already_committed": []}
        for g in range(self.geo.group_count):
            rec = self.state.stripes[g]
            if rec.committed:
                summary["already_committed"].append(g)
                if not rec.reclaimed:
                    self.reclaim(g)
                    summary["reclaimed"].append(g)
                continue
            if rec.phase == PHASE_FREEZE_COPY:
                self._resume_freeze(g)
                summary["resumed_freeze"].append(g)
            elif rec.phase in (PHASE_DW_COPY, PHASE_MERGE):
                self._resume_dualwrite(g)
                summary["resumed_dualwrite"].append(g)
            elif rec.phase == PHASE_V1:
                if complete:
                    self.migrate_stripe(strategy, g)
                    summary["migrated"].append(g)
            else:
                raise MigrationError(f"stripe {g} in unknown phase {rec.phase!r}")
        self.meta.save(fault=self.fault)
        return summary

    def _resume_freeze(self, g: int) -> None:
        rec = self.state.stripes[g]
        # The v2 image is incomplete/unknown; redo the copy idempotently from
        # the untouched, quiescent v1 stripe.
        rec.copy_blocks = 0
        rec.copy_crc = None
        self.meta.save(fault=self.fault)
        self.copy_stripe(g)
        self.verify_copy(g)
        self.commit_freeze(g)
        self.reclaim(g)

    def _resume_dualwrite(self, g: int) -> None:
        rec = self.state.stripes[g]
        # Old stripe stayed authoritative and received every acknowledged write
        # (old image persisted before the write returned).  Re-copy it fully,
        # then replay the log delta from the persisted watermark w0.
        rec.copy_blocks = 0
        rec.copy_crc = None
        self.meta.save(fault=self.fault)
        self.copy_stripe(g)
        self.verify_copy(g)
        rec.phase = PHASE_MERGE
        self.meta.save(fault=self.fault)
        self.finalize_dualwrite(g)
        self.reclaim(g)

    # ------------------------------------------------------------- reporting
    def stripe_summary(self) -> list[dict]:
        out = []
        for g in range(self.geo.group_count):
            rec = self.state.stripes[g]
            out.append(rec.to_dict())
        return out

    def space_report(self) -> dict:
        def dir_bytes(rel: str) -> int:
            total = 0
            base = os.path.join(self.root, rel)
            if not os.path.isdir(base):
                return 0
            for name in os.listdir(base):
                p = os.path.join(base, name)
                if os.path.isfile(p):
                    total += os.path.getsize(p)
            return total
        v1_on_disk = dir_bytes(V1_DIR)
        v2_on_disk = dir_bytes("layout-v2")
        return {
            "logical_bytes": self.geo.volume_bytes,
            "v1_files_bytes_on_disk": v1_on_disk,
            "v2_files_bytes_on_disk": v2_on_disk,
            "reclaimed_bytes_accounted": self.state.reclaimed_bytes,
        }
