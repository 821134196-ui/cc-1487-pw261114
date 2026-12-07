"""Append-only replication log (WAL) for migration deltas.

Frame format (little-endian)::

    offset  size  field
    0       4     magic = b"RLG1"
    4       1     version = 1
    5       8     sequence number (monotonic, starts at 1)
    13      4     stripe group g
    17      4     logical LBA of the block image
    21      4     payload length dlen
    25      dlen  full logical block image
    25+dlen 4     CRC32 over all preceding bytes (magic..payload)

The log is global to a volume but records carry their stripe id; the migration
watermark ``w0`` is the tail sequence at stripe migration begin, and replay
selects ``stripe == g and seq > w0``.  Replay applies full block images in seq
order, so it is idempotent: a record whose image was already bulk-copied is
re-applied with the same bytes.

A crash may leave a torn tail frame (the injected crashes only happen at
durable boundaries, but the scanner tolerates and truncates a bad tail).
"""

from __future__ import annotations

import os
import struct
import zlib
from dataclasses import dataclass
from typing import Optional

from .constants import LOG_DIR, LOG_FILE
from .fault import FaultInjector
from .iolayer import ensure_dir, fsync_dir, pwrite_all, pread_all

LOG_MAGIC = b"RLG1"
LOG_VERSION = 1
# Fixed header: magic(4) ver(1) seq(Q=8) stripe(I=4) lba(I=4) dlen(I=4)
HEADER_FMT = "<4sB Q I I I"
HEADER_SIZE = struct.calcsize(HEADER_FMT)  # 25
CRC_SIZE = 4


@dataclass(frozen=True)
class LogRecord:
    seq: int
    stripe: int
    lba: int
    data: bytes
    file_offset: int

    def frame(self) -> bytes:
        return build_frame(self.seq, self.stripe, self.lba, self.data)


def build_frame(seq: int, stripe: int, lba: int, data: bytes) -> bytes:
    header = struct.pack(HEADER_FMT, LOG_MAGIC, LOG_VERSION, seq,
                         stripe & 0xFFFFFFFF, lba & 0xFFFFFFFF, len(data))
    body = header + data
    crc = zlib.crc32(body) & 0xFFFFFFFF
    return body + struct.pack("<I", crc)


def parse_frame(buf: bytes, pos: int) -> Optional[tuple[LogRecord, int]]:
    """Parse one frame at ``pos``.

    Returns ``(record, next_pos)`` or ``None`` when the bytes at ``pos`` do not
    form a complete valid frame (torn tail / corruption).
    """
    if len(buf) - pos < HEADER_SIZE + CRC_SIZE:
        return None
    magic, ver, seq, stripe, lba, dlen = struct.unpack_from(HEADER_FMT, buf, pos)
    if magic != LOG_MAGIC or ver != LOG_VERSION:
        return None
    if dlen > 16 * 1024 * 1024:  # sanity bound: block images are 4 KiB
        return None
    frame_end = pos + HEADER_SIZE + dlen + CRC_SIZE
    if frame_end > len(buf):
        return None
    payload = buf[pos + HEADER_SIZE:pos + HEADER_SIZE + dlen]
    (stored_crc,) = struct.unpack_from("<I", buf, pos + HEADER_SIZE + dlen)
    actual_crc = zlib.crc32(buf[pos:pos + HEADER_SIZE + dlen]) & 0xFFFFFFFF
    if stored_crc != actual_crc:
        return None
    rec = LogRecord(seq=seq, stripe=stripe, lba=lba, data=bytes(payload),
                    file_offset=pos)
    return rec, frame_end


class ReplicationLog:
    def __init__(self, root: str, fault: Optional[FaultInjector] = None):
        self.root = root
        self.path = os.path.join(root, LOG_DIR, LOG_FILE)
        self.fault = fault
        self.fd: Optional[int] = None
        self.end_offset = 0
        self._next_seq = 1
        self._records: list[LogRecord] = []
        self._valid_end = 0

    # -- lifecycle ---------------------------------------------------------
    def open(self) -> "ReplicationLog":
        ensure_dir(os.path.dirname(self.path))
        self.fd = os.open(self.path, os.O_RDWR | os.O_CREAT, 0o644)
        self.scan()
        return self

    def close(self) -> None:
        if self.fd is not None:
            os.close(self.fd)
            self.fd = None

    def __enter__(self) -> "ReplicationLog":
        return self.open()

    def __exit__(self, *exc) -> None:
        self.close()

    # -- scanning / recovery ----------------------------------------------
    def scan(self) -> list[LogRecord]:
        assert self.fd is not None
        size = os.fstat(self.fd).st_size
        if size == 0:
            self._records = []
            self._valid_end = 0
            self.end_offset = 0
            self._next_seq = 1
            return self._records
        raw = pread_all(self.fd, size, 0, fault=None, tag="log-read")
        records: list[LogRecord] = []
        pos = 0
        valid_end = 0
        while pos < len(raw):
            parsed = parse_frame(raw, pos)
            if parsed is None:
                break
            rec, next_pos = parsed
            records.append(rec)
            valid_end = next_pos
            pos = next_pos
        self._records = records
        self._valid_end = valid_end
        self.end_offset = valid_end
        if records:
            self._next_seq = max(r.seq for r in records) + 1
        else:
            self._next_seq = 1
        return records

    def truncate_torn_tail(self) -> bool:
        """Drop an incomplete/corrupt tail frame so appends stay contiguous."""
        assert self.fd is not None
        size = os.fstat(self.fd).st_size
        if self._valid_end == size:
            return False
        os.ftruncate(self.fd, self._valid_end)
        os.fsync(self.fd)
        fsync_dir(os.path.dirname(self.path))
        self.end_offset = self._valid_end
        return True

    # -- append ------------------------------------------------------------
    def append(self, stripe: int, lba: int, data: bytes) -> int:
        """Append one block-image record, fsync it, return its sequence."""
        assert self.fd is not None
        seq = self._next_seq
        frame = build_frame(seq, stripe, lba, data)
        pwrite_all(self.fd, frame, self.end_offset, fault=self.fault, tag="log")
        os.fsync(self.fd)
        self.end_offset += len(frame)
        self._next_seq = seq + 1
        self._records.append(LogRecord(seq=seq, stripe=stripe, lba=lba,
                                       data=bytes(data), file_offset=self.end_offset - len(frame)))
        return seq

    # -- query -------------------------------------------------------------
    def tail_seq(self) -> int:
        return self._next_seq - 1

    def records(self, stripe: Optional[int] = None, after: int = 0) -> list[LogRecord]:
        out = []
        for r in self._records:
            if stripe is not None and r.stripe != stripe:
                continue
            if r.seq <= after:
                continue
            out.append(r)
        out.sort(key=lambda r: r.seq)
        return out

    def record_count(self, stripe: Optional[int] = None) -> int:
        return len(self.records(stripe=stripe))
