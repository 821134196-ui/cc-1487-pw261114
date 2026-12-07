"""Fault injection: hard process exit and target short writes.

Two independent fault families are supported:

* **Crash injection** at named migration boundaries (``after_meta_begin``,
  ``after_copy_block``, ``after_copy_verify``, ``after_replay_record``,
  ``after_replay_drain``, ``after_commit``, ``after_unlink``, ...).  In CLI
  worker/recovery processes the crash is a real ``os._exit(137)`` -- no Python
  cleanup, simulating process kill / sudden exit while every durability
  boundary has already been fsynced.  In in-process unit tests
  ``exit_on_crash=False`` raises :class:`SimulatedCrash` so the test can close
  the volume and reopen it to exercise recovery.

* **Short-write injection** on the low-level write path.  A configured tag
  (``v1`` / ``v2`` / ``log`` / ``meta``) gets a forced short ``os.pwrite`` every
  ``every`` logical writes; :func:`stripe_migration.iolayer.pwrite_all` loops
  until the full payload is persisted, exactly as a correct IO layer must.
"""

from __future__ import annotations

import os
import sys
from dataclasses import dataclass, field
from typing import Any, Optional

from .constants import CRASH_EXIT_CODE


class SimulatedCrash(Exception):
    """Raised in-process when a crash point is hit (test mode only)."""

    def __init__(self, point: str, ctx: Optional[dict] = None):
        super().__init__(f"simulated crash at {point} ctx={ctx}")
        self.point = point
        self.ctx = ctx or {}


@dataclass
class CrashSpec:
    point: str
    stripe: Optional[int] = None
    block: Optional[int] = None
    seq: Optional[int] = None

    @classmethod
    def from_args(cls, point: Optional[str], stripe: Optional[int] = None,
                  block: Optional[int] = None, seq: Optional[int] = None) -> Optional["CrashSpec"]:
        if not point:
            return None
        return cls(point=point, stripe=stripe, block=block, seq=seq)

    def matches(self, point: str, g: Optional[int] = None,
                block: Optional[int] = None, seq: Optional[int] = None) -> bool:
        if self.point != point:
            return False
        if self.stripe is not None and g != self.stripe:
            return False
        if self.block is not None and block != self.block:
            return False
        if self.seq is not None and seq != self.seq:
            return False
        return True

    def to_dict(self) -> dict[str, Any]:
        return {"point": self.point, "stripe": self.stripe,
                "block": self.block, "seq": self.seq}


@dataclass
class ShortWriteRule:
    """Force a short write of at most ``length`` bytes on every ``every``-th
    logical write to a tagged destination."""

    every: int = 3
    length: int = 256

    @classmethod
    def from_dict(cls, d: dict) -> "ShortWriteRule":
        return cls(every=int(d.get("every", 3)), length=int(d.get("length", 256)))


class FaultInjector:
    def __init__(self,
                 crash: Optional[CrashSpec] = None,
                 short_writes: Optional[dict[str, ShortWriteRule]] = None,
                 exit_on_crash: bool = True):
        self.crash = crash
        self.short_writes = short_writes or {}
        self.exit_on_crash = exit_on_crash
        # Number of pwrite_all invocations per tag (logical writes).
        self._write_calls: dict[str, int] = {}
        self.short_events: list[dict] = []
        self.crash_hits: list[dict] = []

    @classmethod
    def from_config(cls, config: Optional[dict], exit_on_crash: bool = True) -> "FaultInjector":
        """Build from a JSON-ish config::

            {"crash": {"point": "after_copy_block", "stripe": 2, "block": 4},
             "short_writes": {"v2": {"every": 3, "length": 1024},
                              "log": {"every": 4, "length": 64}}}
        """
        if not config:
            return cls(exit_on_crash=exit_on_crash)
        crash = None
        if config.get("crash"):
            c = config["crash"]
            crash = CrashSpec(point=c["point"], stripe=c.get("stripe"),
                              block=c.get("block"), seq=c.get("seq"))
        rules = {tag: ShortWriteRule.from_dict(rule)
                 for tag, rule in (config.get("short_writes") or {}).items()}
        return cls(crash=crash, short_writes=rules, exit_on_crash=exit_on_crash)

    def short_length(self, tag: str, remaining: int) -> Optional[int]:
        """Return a forced short chunk length for the current write iteration,
        or ``None`` to write the full remaining payload."""
        rule = self.short_writes.get(tag)
        if rule is None:
            return None
        n = self._write_calls.get(tag, 0)
        self._write_calls[tag] = n + 1
        if (n + 1) % max(1, rule.every) != 0:
            return None
        if remaining <= 1:
            return None
        forced = max(1, min(rule.length, remaining - 1))
        self.short_events.append({"tag": tag, "call": n + 1, "forced": forced,
                                  "remaining": remaining})
        return forced

    def maybe_crash(self, point: str, g: Optional[int] = None,
                    block: Optional[int] = None, seq: Optional[int] = None,
                    **extra: Any) -> None:
        """Fire the configured crash point if the context matches."""
        if self.crash is None or not self.crash.matches(point, g=g, block=block, seq=seq):
            return
        ctx = {"point": point, "g": g, "block": block, "seq": seq, **extra}
        self.crash_hits.append(ctx)
        if self.exit_on_crash:
            # Flush stdio so any final diagnostics are visible; then exit hard.
            try:
                sys.stdout.flush()
                sys.stderr.flush()
            except Exception:
                pass
            os._exit(CRASH_EXIT_CODE)
        raise SimulatedCrash(point, ctx)

    def stats(self) -> dict:
        return {"write_calls": dict(self._write_calls),
                "short_events": list(self.short_events),
                "crash_hits": list(self.crash_hits)}
