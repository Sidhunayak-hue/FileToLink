"""Bounded, pure-Python Matroska/WebM track metadata inspection.

This parser reads only a caller-supplied prefix. It never scans Cluster payloads or
attempts to decode media frames; codec IDs come from the Matroska Tracks element.
"""
from __future__ import annotations

from typing import Any

EBML_ID = b"\x1a\x45\xdf\xa3"
SEGMENT_ID = b"\x18\x53\x80\x67"
TRACKS_ID = b"\x16\x54\xae\x6b"
TRACK_ENTRY_ID = b"\xae"
TRACK_TYPE_ID = b"\x83"
CODEC_ID = b"\x86"
CODEC_NAME_ID = b"\x25\x86\x88"
LANGUAGE_ID = b"\x22\xb5\x9c"
NAME_ID = b"\x53\x6e"
FLAG_DEFAULT_ID = b"\x88"
FLAG_FORCED_ID = b"\x55\xaa"
VIDEO_ID = b"\xe0"
AUDIO_ID = b"\xe1"


class EBMLParseError(ValueError):
    """The supplied prefix is not sufficient to parse the required EBML metadata."""


def _vint(data: bytes, pos: int, *, keep_marker: bool = False) -> tuple[int, int]:
    if pos >= len(data):
        raise EBMLParseError("truncated EBML variable integer")
    first = data[pos]
    mask = 0x80
    length = 1
    while length <= 8 and not first & mask:
        mask >>= 1
        length += 1
    if length > 8 or pos + length > len(data):
        raise EBMLParseError("invalid or truncated EBML variable integer")
    value = first if keep_marker else first & (mask - 1)
    for byte in data[pos + 1:pos + length]:
        value = (value << 8) | byte
    return value, length


def _element(data: bytes, pos: int) -> tuple[bytes, int, int, int]:
    element_id, id_len = _vint(data, pos, keep_marker=True)
    size, size_len = _vint(data, pos + id_len)
    size_bytes = size_len
    unknown = size == (1 << (7 * size_len)) - 1
    payload_start = pos + id_len + size_len
    payload_end = len(data) if unknown else payload_start + size
    if payload_end > len(data):
        raise EBMLParseError("element extends beyond bounded probe prefix")
    return element_id.to_bytes(id_len, "big"), payload_start, payload_end, payload_end


def _uint(data: bytes) -> int:
    return int.from_bytes(data, "big")


def _text(data: bytes) -> str:
    return data.decode("utf-8", errors="replace").rstrip("\x00")


def _children(data: bytes, start: int, end: int):
    pos = start
    while pos < end:
        element_id, payload_start, payload_end, next_pos = _element(data, pos)
        if next_pos <= pos:
            raise EBMLParseError("invalid EBML element length")
        yield element_id, payload_start, payload_end
        pos = next_pos


def _track(data: bytes, start: int, end: int) -> dict[str, Any]:
    item: dict[str, Any] = {}
    for element_id, pstart, pend in _children(data, start, end):
        raw = data[pstart:pend]
        if element_id == TRACK_TYPE_ID:
            item["track_type"] = _uint(raw)
        elif element_id == CODEC_ID:
            item["codec_id"] = _text(raw)
        elif element_id == CODEC_NAME_ID:
            item["codec_name"] = _text(raw)
        elif element_id == LANGUAGE_ID:
            item["language"] = _text(raw)
        elif element_id == NAME_ID:
            item["name"] = _text(raw)
        elif element_id == FLAG_DEFAULT_ID:
            item["default"] = bool(_uint(raw))
        elif element_id == FLAG_FORCED_ID:
            item["forced"] = bool(_uint(raw))
        elif element_id == VIDEO_ID:
            item["video"] = {"metadata_present": True}
        elif element_id == AUDIO_ID:
            item["audio"] = {"metadata_present": True}
    kind = {1: "video", 2: "audio", 17: "subtitle"}.get(item.get("track_type"), "other")
    item["kind"] = kind
    return item


def probe_matroska(prefix: bytes, *, max_bytes: int = 8 * 1024 * 1024) -> dict[str, Any]:
    """Extract container and track codec IDs from at most max_bytes of file data."""
    if not isinstance(prefix, bytes):
        raise TypeError("prefix must be bytes")
    if max_bytes < 1:
        raise ValueError("max_bytes must be positive")
    data = prefix[:max_bytes]
    result: dict[str, Any] = {
        "container": None,
        "video": [],
        "audio": [],
        "subtitles": [],
        "probe_bytes": len(data),
        "probe_limit_bytes": max_bytes,
        "complete": False,
    }
    if not data.startswith(EBML_ID):
        result["error"] = "Not an EBML/Matroska or WebM file (EBML signature missing)"
        return result

    result["container"] = "Matroska/WebM (EBML)"
    segment_found = False
    tracks_found = False
    try:
        for element_id, pstart, pend in _children(data, 0, len(data)):
            if element_id != SEGMENT_ID:
                continue
            segment_found = True
            for child_id, cstart, cend in _children(data, pstart, pend):
                if child_id != TRACKS_ID:
                    continue
                tracks_found = True
                for entry_id, estart, eend in _children(data, cstart, cend):
                    if entry_id != TRACK_ENTRY_ID:
                        continue
                    track = _track(data, estart, eend)
                    target = {
                        "video": "video",
                        "audio": "audio",
                        "subtitle": "subtitles",
                    }.get(track["kind"])
                    if target:
                        result[target].append(track)
                break
            break
    except EBMLParseError as error:
        result["parse_warning"] = str(error)

    result["tracks_found"] = tracks_found
    result["complete"] = tracks_found
    if not segment_found:
        result["parse_warning"] = "EBML header found, but Segment is outside the bounded prefix"
    elif not tracks_found and "parse_warning" not in result:
        result["parse_warning"] = "Tracks element was not found within the bounded prefix"
    return result
