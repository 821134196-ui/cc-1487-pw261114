"""Deterministic content generation and checksum helpers.

The verification harness needs a *known* logical image: every base block is
generated from ``(lba, seq, seed)`` with a PRNG so that a reader can detect
mis-routing (the block header carries the logical LBA) and corruption (the
verifier computes CRC32 / SHA-256 over the logical content).
"""

from __future__ import annotations

import hashlib
import random
import struct
import zlib
from typing import Iterable

from .constants import BLOCK_BYTES, BLOCK_MAGIC, HEADER_LEN

_MASK64 = (1 << 64) - 1


def gen_block(lba: int, seq: int, seed: int, block_bytes: int = BLOCK_BYTES) -> bytes:
    """Generate one deterministic workload block for logical ``lba``.

    Layout::

        [0:8]   magic ``SMIGSTRP``
        [8:12]  logical LBA (u32 LE)
        [12:20] write sequence (u64 LE; 0 = base pattern)
        [20:28] volume seed (u64 LE)
        [28:32] reserved (u32 LE, zero)
        [32:]   deterministic PRNG body
    """
    if block_bytes < HEADER_LEN:
        raise ValueError("block too small")
    buf = bytearray(block_bytes)
    buf[0:8] = BLOCK_MAGIC
    struct.pack_into("<IQQI", buf, 8, lba & 0xFFFFFFFF, seq & _MASK64,
                     seed & _MASK64, 0)
    rng = random.Random(
        (seed ^ ((lba + 1) * 0x9E3779B97F4A7C15) ^ ((seq + 1) * 0xBF58476D1CE4E5B9))
        & _MASK64
    )
    pos = HEADER_LEN
    while pos + 8 <= block_bytes:
        struct.pack_into("<Q", buf, pos, rng.getrandbits(64))
        pos += 8
    if pos < block_bytes:
        buf[pos:block_bytes] = rng.randbytes(block_bytes - pos)
    return bytes(buf)


def read_block_header(block: bytes) -> dict:
    """Parse the routing marker header; return ``magic_ok`` and embedded LBA."""
    if len(block) < HEADER_LEN:
        return {"magic_ok": False, "embedded_lba": None, "seq": None, "seed": None}
    magic_ok = block[0:8] == BLOCK_MAGIC
    lba, seq, seed, _reserved = struct.unpack_from("<IQQI", block, 8)
    return {
        "magic_ok": magic_ok,
        "embedded_lba": lba if magic_ok else None,
        "seq": seq,
        "seed": seed,
    }


def crc32_bytes(data: bytes, crc: int = 0) -> int:
    return zlib.crc32(data, crc) & 0xFFFFFFFF


def block_crcs(image: bytes, block_bytes: int = BLOCK_BYTES) -> list[int]:
    """CRC32 of every block in a contiguous logical image."""
    if len(image) % block_bytes != 0:
        raise ValueError("image length is not a multiple of block size")
    out = []
    for off in range(0, len(image), block_bytes):
        out.append(crc32_bytes(image[off:off + block_bytes]))
    return out


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def image_fingerprint(image: bytes, block_bytes: int = BLOCK_BYTES) -> dict:
    """Per-block CRC32 list plus a whole-image SHA-256 (the checksum manifest)."""
    return {
        "block_bytes": block_bytes,
        "block_count": len(image) // block_bytes,
        "crc32": block_crcs(image, block_bytes),
        "sha256": sha256_bytes(image),
    }


def apply_op_to_image(image: bytearray, offset: int, data: bytes) -> None:
    """Patch a logical image in place with one write (byte-exact semantics)."""
    end = offset + len(data)
    if offset < 0 or end > len(image):
        raise ValueError(f"write [{offset}:{end}] outside image of {len(image)}")
    image[offset:end] = data


def build_base_image(blocks: int, seed: int, block_bytes: int = BLOCK_BYTES) -> bytearray:
    img = bytearray(blocks * block_bytes)
    for lba in range(blocks):
        img[lba * block_bytes:(lba + 1) * block_bytes] = gen_block(
            lba, seq=0, seed=seed, block_bytes=block_bytes
        )
    return img


def random_byte_payload(length: int, seed: int, salt: int) -> bytes:
    """Deterministic arbitrary byte payload for small-range overwrite ops."""
    rng = random.Random((seed ^ (salt * 0xD1B54A32D192ED03)) & _MASK64)
    return rng.randbytes(length)


def summarize_crc_list(crcs: Iterable[int]) -> str:
    return ",".join(f"{c:08x}" for c in crcs)
