"""Durable ordinary-file IO helpers.

All data movement goes through :func:`pwrite_all` / :func:`pread_all`, which
loop over short ``os.pwrite``/``os.pread`` results.  A :class:`FaultInjector`
may additionally force a short destination write to prove the loop completes
the full payload.  Metadata updates are atomic (temp file + ``os.replace`` +
directory fsync).
"""

from __future__ import annotations

import errno
import json
import os
from typing import Any, Optional

from .fault import FaultInjector


def pwrite_all(fd: int, data: bytes, offset: int,
               fault: Optional[FaultInjector] = None, tag: str = "data") -> int:
    """Write all of ``data`` at ``offset``; never return on a short write.

    Returns the number of bytes written (always ``len(data)``).
    """
    data = bytes(data)
    view = memoryview(data)
    total = len(data)
    written = 0
    while written < total:
        remaining = total - written
        chunk_len = remaining
        if fault is not None:
            forced = fault.short_length(tag, remaining)
            if forced is not None:
                chunk_len = forced
        try:
            w = os.pwrite(fd, view[written:written + chunk_len], offset + written)
        except InterruptedError:
            continue
        except OSError as exc:
            if exc.errno == errno.EINTR:
                continue
            raise
        if w is None or w <= 0:
            raise OSError(errno.EIO,
                          f"short/zero pwrite: fd={fd} offset={offset + written} "
                          f"requested={chunk_len} result={w}")
        written += int(w)
    return written


def pread_all(fd: int, size: int, offset: int,
              fault: Optional[FaultInjector] = None, tag: str = "read") -> bytes:
    """Read exactly ``size`` bytes at ``offset``; loop over short reads."""
    chunks: list[bytes] = []
    got = 0
    while got < size:
        try:
            chunk = os.pread(fd, size - got, offset + got)
        except InterruptedError:
            continue
        except OSError as exc:
            if exc.errno == errno.EINTR:
                continue
            raise
        if not chunk:
            break
        chunks.append(chunk)
        got += len(chunk)
    if got != size:
        raise EOFError(f"short read at offset {offset}: wanted {size}, got {got}")
    return b"".join(chunks)


def fsync_dir(path: str) -> None:
    """Fsync a directory so renames/unlinks within it are durable."""
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def ensure_dir(path: str) -> str:
    os.makedirs(path, exist_ok=True)
    return path


def atomic_write_json(path: str, obj: Any, fault: Optional[FaultInjector] = None) -> None:
    """Atomically persist a JSON object via temp + rename + fsync."""
    directory = os.path.dirname(path) or "."
    ensure_dir(directory)
    tmp = os.path.join(directory, f".{os.path.basename(path)}.tmp.{os.getpid()}")
    payload = json.dumps(obj, indent=2, sort_keys=True, ensure_ascii=False).encode("utf-8")
    fd = os.open(tmp, os.O_RDWR | os.O_CREAT | os.O_TRUNC, 0o644)
    try:
        pwrite_all(fd, payload, 0, fault=fault, tag="meta")
        os.fsync(fd)
    finally:
        os.close(fd)
    os.replace(tmp, path)
    fsync_dir(directory)


def read_json(path: str) -> Any:
    with open(path, "r", encoding="utf-8") as fh:
        return json.load(fh)


def append_jsonl(path: str, record: dict, fsync: bool = True) -> None:
    """Append one JSON line to a workload journal, durable when requested."""
    line = (json.dumps(record, sort_keys=True, ensure_ascii=False) + "\n").encode("utf-8")
    fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_APPEND, 0o644)
    try:
        # O_APPEND + write loop on os.write; pwrite is not used here because the
        # offset is the file end and O_APPEND gives the atomic append position.
        view = memoryview(line)
        written = 0
        while written < len(line):
            w = os.write(fd, view[written:])
            if w <= 0:
                raise OSError(errno.EIO, "short journal append")
            written += w
        if fsync:
            os.fsync(fd)
    finally:
        os.close(fd)


def read_jsonl(path: str) -> list[dict]:
    if not os.path.exists(path):
        return []
    out: list[dict] = []
    with open(path, "r", encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if line:
                out.append(json.loads(line))
    return out
