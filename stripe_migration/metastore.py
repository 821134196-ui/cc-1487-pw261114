"""Durable mapping metadata: the per-stripe state machine.

``meta/state.json`` is the single source of truth for read routing.  Every
transition is persisted with an atomic temp+rename (plus directory fsync), so
a process exit at any point leaves a state the next opener can recover from.

Routing rule (the core safety invariant)::

    StripeState.committed is True  -> read route uses MappingV2 (new location)
    otherwise                      -> read route uses MappingV1 (old location)

A stripe in ``freeze_copy`` / ``dw_copy`` / ``merge`` therefore never serves
reads from a half-copied new stripe: the new location is only selected by the
single atomic commit that flips ``committed`` to True together with phase
``v2``.
"""

from __future__ import annotations

import os
import threading
from dataclasses import dataclass, field
from typing import Optional

from .constants import (
    META_FILE,
    META_DIR,
    PHASE_V1,
)
from .fault import FaultInjector
from .iolayer import atomic_write_json, read_json
from .mappings import Geometry


@dataclass
class StripeState:
    g: int
    phase: str = PHASE_V1
    strategy: Optional[str] = None      # "freeze" | "dualwrite"
    committed: bool = False             # routing switch has atomically landed
    reclaimed: bool = False             # old location file has been removed
    copy_blocks: int = 0                # blocks durably copied to v2
    copy_crc: Optional[int] = None     # running CRC32 of copied block stream
    w0: int = 0                         # log tail seq at dual-write begin
    w1: int = 0                         # log seq fully replayed at commit
    note: str = ""

    def to_dict(self) -> dict:
        return {
            "g": self.g,
            "phase": self.phase,
            "strategy": self.strategy,
            "committed": self.committed,
            "reclaimed": self.reclaimed,
            "copy_blocks": self.copy_blocks,
            "copy_crc": self.copy_crc,
            "w0": self.w0,
            "w1": self.w1,
            "note": self.note,
        }

    @classmethod
    def from_dict(cls, d: dict) -> "StripeState":
        return cls(
            g=int(d["g"]),
            phase=str(d.get("phase", PHASE_V1)),
            strategy=d.get("strategy"),
            committed=bool(d.get("committed", False)),
            reclaimed=bool(d.get("reclaimed", False)),
            copy_blocks=int(d.get("copy_blocks", 0)),
            copy_crc=d.get("copy_crc"),
            w0=int(d.get("w0", 0)),
            w1=int(d.get("w1", 0)),
            note=str(d.get("note", "")),
        )


@dataclass
class VolumeState:
    geometry: Geometry
    meta_seq: int = 0
    reclaimed_bytes: int = 0
    stripes: dict[int, StripeState] = field(default_factory=dict)

    def to_dict(self) -> dict:
        return {
            "version": 1,
            "meta_seq": self.meta_seq,
            "reclaimed_bytes": self.reclaimed_bytes,
            "geometry": self.geometry.to_dict(),
            "stripes": {str(g): s.to_dict() for g, s in sorted(self.stripes.items())},
        }

    @classmethod
    def from_dict(cls, d: dict) -> "VolumeState":
        geo = Geometry.from_dict(d["geometry"])
        stripes = {int(g): StripeState.from_dict(sd)
                   for g, sd in (d.get("stripes") or {}).items()}
        return cls(geometry=geo, meta_seq=int(d.get("meta_seq", 0)),
                   reclaimed_bytes=int(d.get("reclaimed_bytes", 0)),
                   stripes=stripes)


class MetaStore:
    def __init__(self, root: str):
        self.root = root
        self.dir = os.path.join(root, META_DIR)
        self.path = os.path.join(self.dir, META_FILE)
        self._lock = threading.RLock()
        self.state: Optional[VolumeState] = None

    # -- creation / loading ------------------------------------------------
    def initialize(self, geo: Geometry) -> VolumeState:
        os.makedirs(self.dir, exist_ok=True)
        state = VolumeState(geometry=geo)
        for g in range(geo.group_count):
            state.stripes[g] = StripeState(g=g)
        self.state = state
        self.save()
        return state

    def exists(self) -> bool:
        return os.path.exists(self.path)

    def load(self) -> VolumeState:
        with self._lock:
            data = read_json(self.path)
            self.state = VolumeState.from_dict(data)
            return self.state

    # -- persistence ------------------------------------------------------
    def save(self, fault: Optional[FaultInjector] = None) -> int:
        """Atomically persist the full state and bump ``meta_seq``."""
        with self._lock:
            assert self.state is not None
            self.state.meta_seq += 1
            atomic_write_json(self.path, self.state.to_dict(), fault=fault)
            return self.state.meta_seq

    def get(self, g: int) -> StripeState:
        assert self.state is not None
        return self.state.stripes[g]

    def snapshot_dict(self) -> dict:
        assert self.state is not None
        return self.state.to_dict()
