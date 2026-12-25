"""Modbus RTU helpers: CRC-16, request builder, response parser, register decoding.

Pure standard library - used by the add-on and by the unit tests.
"""
from __future__ import annotations

import struct
from typing import Any

# ---------------------------------------------------------------------------
# CRC-16/Modbus (poly 0xA001, init 0xFFFF, transmitted low byte first)
# ---------------------------------------------------------------------------


def crc16(data: bytes) -> int:
    crc = 0xFFFF
    for b in data:
        crc ^= b
        for _ in range(8):
            if crc & 1:
                crc = (crc >> 1) ^ 0xA001
            else:
                crc >>= 1
    return crc & 0xFFFF


def add_crc(frame: bytes) -> bytes:
    c = crc16(frame)
    return frame + bytes((c & 0xFF, c >> 8))


def crc_ok(frame: bytes) -> bool:
    if len(frame) < 4:
        return False
    return crc16(frame[:-2]) == (frame[-2] | (frame[-1] << 8))


def hex_norm(s: str) -> str:
    return "".join(ch for ch in s if ch in "0123456789abcdefABCDEF")


def build_read_request(slave: int, function: int, start: int, count: int) -> bytes:
    """Build a read request (01/02/03/04) with CRC."""
    if function not in (1, 2, 3, 4):
        raise ValueError("function must be 1..4")
    body = struct.pack(">BBHH", slave & 0xFF, function, start & 0xFFFF, count & 0xFFFF)
    return add_crc(body)


def build_write_single(slave: int, address: int, value: int) -> bytes:
    body = struct.pack(">BBHH", slave & 0xFF, 0x06, address & 0xFFFF, value & 0xFFFF)
    return add_crc(body)


def build_write_registers(slave: int, address: int, values: list[int]) -> bytes:
    """Build a Modbus function 16 (write multiple holding registers) request."""
    vals = [int(v) & 0xFFFF for v in values]
    if not 1 <= len(vals) <= 123:
        raise ValueError("values must contain 1..123 registers")
    body = struct.pack(">BBHHB", slave & 0xFF, 0x10, address & 0xFFFF, len(vals), len(vals) * 2)
    body += b"".join(struct.pack(">H", v) for v in vals)
    return add_crc(body)


def parse_request(frame: bytes) -> dict[str, Any] | None:
    """Parse a RTU read request (as stored in ET2200's uart heartbeat pkg)."""
    if len(frame) < 8 or not crc_ok(frame):
        return None
    slave, function = frame[0], frame[1]
    if function not in (1, 2, 3, 4):
        return None
    start, count = struct.unpack(">HH", frame[2:6])
    return {"slave": slave, "function": function, "start": start, "count": count}


# ---------------------------------------------------------------------------
# Response parsing
# ---------------------------------------------------------------------------


def parse_response(frame: bytes) -> dict[str, Any]:
    """Parse a Modbus RTU response frame.

    Returns a dict with ok/slave/function and either ``words`` (registers) or
    ``bits`` (coils/discrete inputs), or ``error``.
    """
    if len(frame) < 5:
        return {"ok": False, "error": "frame_too_short"}
    if not crc_ok(frame):
        return {"ok": False, "error": "bad_crc"}
    slave, function = frame[0], frame[1]
    if function & 0x80:
        return {
            "ok": False,
            "slave": slave,
            "function": function & 0x7F,
            "error": "exception_%d" % frame[2],
        }
    if function in (3, 4):
        bc = frame[2]
        if len(frame) != 5 + bc:
            return {"ok": False, "slave": slave, "function": function, "error": "length_mismatch"}
        if bc % 2:
            return {"ok": False, "slave": slave, "function": function, "error": "odd_byte_count"}
        data = frame[3 : 3 + bc]
        words = list(struct.unpack(">" + "H" * (bc // 2), data)) if bc else []
        return {
            "ok": True,
            "slave": slave,
            "function": function,
            "byte_count": bc,
            "words": words,
            "data_hex": data.hex().upper(),
        }
    if function in (1, 2):
        bc = frame[2]
        if len(frame) != 5 + bc:
            return {"ok": False, "slave": slave, "function": function, "error": "length_mismatch"}
        data = frame[3 : 3 + bc]
        bits = [(data[i // 8] >> (i % 8)) & 1 for i in range(bc * 8)]
        return {"ok": True, "slave": slave, "function": function, "byte_count": bc, "bits": bits}
    if function in (5, 6):
        if len(frame) != 8:
            return {"ok": False, "slave": slave, "function": function, "error": "length_mismatch"}
        addr, val = struct.unpack(">HH", frame[2:6])
        return {"ok": True, "slave": slave, "function": function, "address": addr, "value": val}
    if function == 16:
        if len(frame) != 8:
            return {"ok": False, "slave": slave, "function": function, "error": "length_mismatch"}
        addr, cnt = struct.unpack(">HH", frame[2:6])
        return {"ok": True, "slave": slave, "function": function, "address": addr, "count": cnt}
    return {"ok": False, "slave": slave, "function": function, "error": "unsupported_function"}


# ---------------------------------------------------------------------------
# Register decoding
# ---------------------------------------------------------------------------

#: number of 16-bit words per type
TYPE_WORDS = {
    "uint16": 1,
    "int16": 1,
    "uint32": 2,
    "int32": 2,
    "float32": 2,
    "float64": 4,
    "bool": 1,
}

SUPPORTED_TYPES = tuple(TYPE_WORDS)


def decode_value(words: list[int], index: int, dtype: str, word_order: str = "big") -> Any:
    """Decode one value from a list of 16-bit words starting at ``index``."""
    dtype = (dtype or "uint16").lower()
    if dtype not in TYPE_WORDS:
        raise ValueError("unsupported type: %s" % dtype)
    n = TYPE_WORDS[dtype]
    if index < 0 or index + n > len(words):
        raise IndexError("register out of range")
    chunk = words[index : index + n]
    if word_order == "little" and n > 1:
        chunk = list(reversed(chunk))
    data = struct.pack(">" + "H" * n, *chunk)
    if dtype == "uint16":
        return chunk[0]
    if dtype == "int16":
        return struct.unpack(">h", data)[0]
    if dtype == "bool":
        return bool(chunk[0])
    if dtype == "uint32":
        return struct.unpack(">I", data)[0]
    if dtype == "int32":
        return struct.unpack(">i", data)[0]
    if dtype == "float32":
        return struct.unpack(">f", data)[0]
    if dtype == "float64":
        return struct.unpack(">d", data)[0]
    raise ValueError(dtype)


def decode_register(reg: dict[str, Any], words: list[int], start: int) -> Any:
    """Decode one configured register against a response from ``start``.

    Returns ``None`` when the register lies outside of the received range.
    """
    addr = int(reg.get("address", 0))
    dtype = (reg.get("type") or "uint16").lower()
    n = TYPE_WORDS.get(dtype, 1)
    idx = addr - int(start)
    if idx < 0 or idx + n > len(words):
        return None
    raw = decode_value(words, idx, dtype, reg.get("word_order") or "big")
    if dtype == "bool":
        return bool(raw)
    # 中盛 SHT30 手冊：溫度為 16 位無符號整數，固定 1 位小數；
    # 負溫度以「>=10000」編碼：實際值 = -1 × (寄存器 - 10000) × 0.1
    if reg.get("sign_mode") == "offset10000" and int(raw) >= 10000:
        raw = -(int(raw) - 10000)
    scale = float(reg.get("scale", 1) or 1)
    offset = float(reg.get("offset", 0) or 0)
    value = float(raw) * scale + offset
    precision = reg.get("precision")
    if precision is not None and str(precision) != "":
        try:
            value = round(value, int(precision))
        except (TypeError, ValueError):
            pass
    else:
        value = round(value, 3)
    # -0.0 -> 0.0
    if value == 0:
        value = 0.0
    return value


def decode_bits(reg: dict[str, Any], bits: list[int], start: int) -> Any:
    """Decode a coil/discrete-input register definition."""
    addr = int(reg.get("address", 0))
    idx = addr - int(start)
    if idx < 0 or idx >= len(bits):
        return None
    return bits[idx] == 1
