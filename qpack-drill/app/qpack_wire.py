"""Minimal, read-only QPACK wire inspector.

The drill's actual QPACK encode/decode is performed by ``pylsqpack``
(ls-qpack).  This module only parses the bytes that pylsqpack produced so the
web page can show:

* decoder feedback instructions (Section Acknowledgment / Stream
  Cancellation / Insert Count Increment) -- the encoder controller uses the
  parsed Section Acknowledgments for its blocked-stream accounting;
* the structure of header blocks (prefix + field representations);
* the structure of encoder-stream instructions (table updates).

The bit layouts mirror the ls-qpack parser shipped inside the installed
``pylsqpack`` wheel (``binding.c`` / bundled ``lsqpack.c``).  In particular
ls-qpack addresses its embedded RFC 9204 static table with the raw integer
value as a zero-based index, which is also what ``pylsqpack.Decoder`` resolves.

The engine does NOT rely on this parser for the blocking verdict: it uses a
throwaway ``pylsqpack.Decoder`` as the ground-truth oracle.  Tests cross-check
the two.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

# RFC 9204 Appendix A static table, in the exact order used by ls-qpack's
# ``static_table[]``.  Wire integer == zero-based position in this list for
# pylsqpack's round trip.
STATIC_TABLE: list[tuple[str, str]] = [
    (":authority", ""),
    (":path", "/"),
    ("age", "0"),
    ("content-disposition", ""),
    ("content-length", "0"),
    ("cookie", ""),
    ("date", ""),
    ("etag", ""),
    ("if-modified-since", ""),
    ("if-none-match", ""),
    ("last-modified", ""),
    ("link", ""),
    ("location", ""),
    ("referer", ""),
    ("set-cookie", ""),
    (":method", "CONNECT"),
    (":method", "DELETE"),
    (":method", "GET"),
    (":method", "HEAD"),
    (":method", "OPTIONS"),
    (":method", "POST"),
    (":method", "PUT"),
    (":scheme", "http"),
    (":scheme", "https"),
    (":status", "103"),
    (":status", "200"),
    (":status", "304"),
    (":status", "404"),
    (":status", "503"),
    ("accept", "*/*"),
    ("accept", "application/dns-message"),
    ("accept-encoding", "gzip, deflate, br"),
    ("accept-ranges", "bytes"),
    ("access-control-allow-headers", "cache-control"),
    ("access-control-allow-headers", "content-type"),
    ("access-control-allow-origin", "*"),
    ("cache-control", "max-age=0"),
    ("cache-control", "max-age=2592000"),
    ("cache-control", "max-age=604800"),
    ("cache-control", "no-cache"),
    ("cache-control", "no-store"),
    ("cache-control", "public, max-age=31536000"),
    ("content-encoding", "br"),
    ("content-encoding", "gzip"),
    ("content-type", "application/dns-message"),
    ("content-type", "application/javascript"),
    ("content-type", "application/json"),
    ("content-type", "application/x-www-form-urlencoded"),
    ("content-type", "image/gif"),
    ("content-type", "image/jpeg"),
    ("content-type", "image/png"),
    ("content-type", "text/css"),
    ("content-type", "text/html; charset=utf-8"),
    ("content-type", "text/plain"),
    ("content-type", "text/plain;charset=utf-8"),
    ("range", "bytes=0-"),
    ("strict-transport-security", "max-age=31536000"),
    ("strict-transport-security", "max-age=31536000; includesubdomains"),
    ("strict-transport-security", "max-age=31536000; includesubdomains; preload"),
    ("vary", "accept-encoding"),
    ("vary", "origin"),
    ("x-content-type-options", "nosniff"),
    ("x-xss-protection", "1; mode=block"),
    (":status", "100"),
    (":status", "204"),
    (":status", "206"),
    (":status", "302"),
    (":status", "400"),
    (":status", "403"),
    (":status", "421"),
    (":status", "425"),
    (":status", "500"),
    ("accept-language", ""),
    ("access-control-allow-credentials", "FALSE"),
    ("access-control-allow-credentials", "TRUE"),
    ("access-control-allow-headers", "*"),
    ("access-control-allow-methods", "get"),
    ("access-control-allow-methods", "get, post, options"),
    ("access-control-allow-methods", "options"),
    ("access-control-expose-headers", "content-length"),
    ("access-control-request-headers", "content-type"),
    ("access-control-request-method", "get"),
    ("access-control-request-method", "post"),
    ("alt-svc", "clear"),
    ("authorization", ""),
    ("content-security-policy", "script-src 'none'; object-src 'none'; base-uri 'none'"),
    ("early-data", "1"),
    ("expect-ct", ""),
    ("forwarded", ""),
    ("if-range", ""),
    ("origin", ""),
    ("purpose", "prefetch"),
    ("server", ""),
    ("timing-allow-origin", "*"),
    ("upgrade-insecure-requests", "1"),
    ("user-agent", ""),
    ("x-forwarded-for", ""),
    ("x-frame-options", "deny"),
    ("x-frame-options", "sameorigin"),
]


class WireParseError(ValueError):
    pass


def read_int(data: bytes, pos: int, prefix_bits: int) -> tuple[int, int]:
    """Decode a QPACK/HPACK-style variable-length integer.

    The low ``prefix_bits`` of the first byte are the prefix; the high bits
    belong to the opcode flags and are ignored.  Continuation bytes use
    7-bit groups with the high bit as the continuation flag.
    """
    if pos >= len(data):
        raise WireParseError(f"truncated integer at {pos}")
    mask = (1 << prefix_bits) - 1
    first = data[pos]
    pos += 1
    value = first & mask
    if value == mask and mask > 0:
        shift = 0
        while True:
            if pos >= len(data):
                raise WireParseError("truncated integer continuation")
            b = data[pos]
            pos += 1
            value += (b & 0x7F) << shift
            shift += 7
            if not (b & 0x80):
                break
    return value, pos


def _read_string(data: bytes, pos: int, prefix_bits: int) -> tuple[dict[str, Any], int]:
    """Skip a QPACK string (Huffman or plain).  Returns (info, new_pos)."""
    if pos >= len(data):
        raise WireParseError("truncated string length")
    first = data[pos]
    huffman = bool(first & (1 << prefix_bits)) if prefix_bits < 8 else bool(first & 0x80)
    # The length integer shares the first byte's low prefix_bits.  For the
    # value string prefix is 7 and the Huffman flag is 0x80.
    length, pos = read_int(data, pos, prefix_bits)
    if pos + length > len(data):
        raise WireParseError(f"string of {length} bytes exceeds buffer at {pos}")
    info = {"length": length, "huffman": huffman}
    return info, pos + length


def static_label(index: int) -> str | None:
    if 0 <= index < len(STATIC_TABLE):
        name, value = STATIC_TABLE[index]
        return f"{name}: {value}" if value else name
    return None


# ---------------------------------------------------------------------------
# Decoder feedback (decoder -> encoder control stream)
# ---------------------------------------------------------------------------

def parse_feedback(data: bytes) -> list[dict[str, Any]]:
    """Parse decoder feedback instructions (RFC 9204 section 5.2)."""
    instructions: list[dict[str, Any]] = []
    pos = 0
    while pos < len(data):
        b = data[pos]
        if b & 0x80:
            sid, pos = read_int(data, pos, 7)
            instructions.append({"kind": "section_ack", "stream_id": sid})
        elif (b & 0xC0) == 0x40:
            sid, pos = read_int(data, pos, 6)
            instructions.append({"kind": "stream_cancellation", "stream_id": sid})
        elif (b & 0xC0) == 0x00:
            increment, pos = read_int(data, pos, 6)
            instructions.append({"kind": "insert_count_increment", "increment": increment})
        else:  # pragma: no cover - defensive
            raise WireParseError(f"unknown feedback opcode 0x{b:02x} at {pos}")
    return instructions


def feedback_summary(instructions: list[dict[str, Any]]) -> str:
    parts = []
    for ins in instructions:
        if ins["kind"] == "section_ack":
            parts.append(f"ACK stream {ins['stream_id']}")
        elif ins["kind"] == "stream_cancellation":
            parts.append(f"CANCEL stream {ins['stream_id']}")
        else:
            parts.append(f"INSERT-COUNT +{ins['increment']}")
    return ", ".join(parts) or "空反馈"


# ---------------------------------------------------------------------------
# Encoder stream (encoder -> decoder control stream): table updates
# ---------------------------------------------------------------------------

def parse_encoder_stream(data: bytes) -> list[dict[str, Any]]:
    """Parse QPACK encoder-stream instructions."""
    instructions: list[dict[str, Any]] = []
    pos = 0
    while pos < len(data):
        start = pos
        b = data[pos]
        if b & 0x80:
            if b & 0x40:
                name_idx, pos = read_int(data, pos, 6)
                val, pos = _read_string(data, pos, 7)
                instructions.append({
                    "kind": "insert_name_ref_static",
                    "name_index": name_idx,
                    "name_label": static_label(name_idx),
                    "value": val,
                    "bytes": pos - start,
                })
            else:
                rel_idx, pos = read_int(data, pos, 6)
                val, pos = _read_string(data, pos, 7)
                instructions.append({
                    "kind": "insert_name_ref_dynamic",
                    "relative_name_index": rel_idx,
                    "value": val,
                    "bytes": pos - start,
                })
        elif b & 0x40:
            # Insert without name reference: name length/Huffman share byte 0.
            name_info, pos = _read_string(data, pos, 5)
            val_info, pos = _read_string(data, pos, 7)
            instructions.append({
                "kind": "insert_literal",
                "name": name_info,
                "value": val_info,
                "bytes": pos - start,
            })
        elif b & 0x20:
            capacity, pos = read_int(data, pos, 5)
            instructions.append({
                "kind": "set_dynamic_table_capacity",
                "capacity": capacity,
                "bytes": pos - start,
            })
        else:
            dup_idx, pos = read_int(data, pos, 5)
            instructions.append({
                "kind": "duplicate",
                "relative_index": dup_idx,
                "bytes": pos - start,
            })
    return instructions


# ---------------------------------------------------------------------------
# Header block
# ---------------------------------------------------------------------------

def parse_header_block(data: bytes) -> dict[str, Any]:
    """Parse a QPACK header block prefix and its field representations.

    Returns a structure description.  ``uses_dynamic`` is True when any
    representation references the dynamic table (including post-base refs).
    """
    pos = 0
    largest_ref, pos = read_int(data, pos, 8)
    if pos >= len(data):
        raise WireParseError("missing delta base byte")
    db_byte = data[pos]
    sign = bool(db_byte & 0x80)
    delta, pos = read_int(data, pos, 7)
    if sign:
        base = largest_ref - (delta + 1)
    else:
        base = largest_ref + delta

    representations: list[dict[str, Any]] = []
    uses_dynamic = False

    def add(rep: dict[str, Any], dynamic: bool) -> None:
        nonlocal uses_dynamic
        rep["offset"] = rep.get("offset", 0)
        representations.append(rep)
        if dynamic:
            uses_dynamic = True

    while pos < len(data):
        start = pos
        b = data[pos]
        if b & 0x80:
            # Indexed Header Field; bit 0x40 set -> static (ls-qpack convention)
            static = bool(b & 0x40)
            index, pos = read_int(data, pos, 6)
            rep: dict[str, Any] = {
                "kind": "indexed_static" if static else "indexed_dynamic",
                "index": index,
                "bytes": pos - start,
            }
            if static:
                rep["label"] = static_label(index)
            else:
                rep["relative_index"] = index
                rep["base"] = base
                if index <= base:
                    rep["absolute_hint"] = base - index
            add(rep, dynamic=not static)
        elif (b & 0xC0) == 0x40:
            # Literal with name reference
            never_index = bool(b & 0x20)
            static = bool(b & 0x10)
            name_idx, pos = read_int(data, pos, 4)
            val, pos = _read_string(data, pos, 7)
            rep = {
                "kind": "literal_name_ref_static" if static else "literal_name_ref_dynamic",
                "never_index": never_index,
                "name_index": name_idx,
                "value": val,
                "bytes": pos - start,
            }
            if static:
                rep["name_label"] = static_label(name_idx)
            else:
                rep["relative_name_index"] = name_idx
                rep["base"] = base
            add(rep, dynamic=not static)
        elif (b & 0xE0) == 0x20:
            # Literal without name reference: name length/Huffman share byte 0
            never_index = bool(b & 0x10)
            name_info, pos = _read_string(data, pos, 3)
            val_info, pos = _read_string(data, pos, 7)
            add({
                "kind": "literal",
                "never_index": never_index,
                "name": name_info,
                "value": val_info,
                "bytes": pos - start,
            }, dynamic=False)
        elif (b & 0xF0) == 0x10:
            # Indexed with post-base index
            idx, pos = read_int(data, pos, 4)
            add({
                "kind": "indexed_post_base",
                "post_base_index": idx,
                "base": base,
                "absolute_hint": base + 1 + idx,
                "bytes": pos - start,
            }, dynamic=True)
        else:
            # Literal with post-base name reference (top nibble 0000)
            never_index = bool(b & 0x08)
            name_idx, pos = read_int(data, pos, 3)
            val, pos = _read_string(data, pos, 7)
            add({
                "kind": "literal_name_ref_post_base",
                "never_index": never_index,
                "post_base_name_index": name_idx,
                "base": base,
                "bytes": pos - start,
            }, dynamic=True)

    return {
        "required_insert_count": largest_ref,
        "delta_base_sign": "-" if sign else "+",
        "delta_base": delta,
        "base": base,
        "representations": representations,
        "uses_dynamic": uses_dynamic,
        "consumed": pos,
        "length": len(data),
    }
