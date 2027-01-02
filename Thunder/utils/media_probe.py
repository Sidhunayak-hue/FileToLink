"""Bounded Matroska/WebM metadata probing with SeekHead-assisted byte ranges."""
from __future__ import annotations

from typing import Any

EBML_ID = b"\x1a\x45\xdf\xa3"
SEGMENT_ID = b"\x18\x53\x80\x67"
SEEK_HEAD_ID = b"\x11\x4d\x9b\x74"
SEEK_ID = b"\x4d\xbb"
SEEK_TARGET_ID = b"\x53\xab"
SEEK_POSITION_ID = b"\x53\xac"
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
    """The supplied bounded bytes are insufficient or invalid."""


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


def _header(data: bytes, pos: int) -> tuple[bytes, int, int, bool]:
    element_id, id_len = _vint(data, pos, keep_marker=True)
    size, size_len = _vint(data, pos + id_len)
    unknown = size == (1 << (7 * size_len)) - 1
    payload = pos + id_len + size_len
    return element_id.to_bytes(id_len, "big"), payload, size, unknown


def _element(data: bytes, pos: int) -> tuple[bytes, int, int, int]:
    element_id, payload, size, unknown = _header(data, pos)
    end = len(data) if unknown else payload + size
    if end > len(data):
        raise EBMLParseError("element extends beyond supplied bounded bytes")
    return element_id, payload, end, end


def _children(data: bytes, start: int, end: int):
    pos = start
    while pos < end:
        element_id, pstart, pend, next_pos = _element(data, pos)
        if next_pos <= pos:
            raise EBMLParseError("invalid EBML element length")
        yield element_id, pstart, pend
        pos = next_pos


def _uint(data: bytes) -> int:
    return int.from_bytes(data, "big")


def _text(data: bytes) -> str:
    return data.decode("utf-8", errors="replace").rstrip("\x00")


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
    item["kind"] = {1: "video", 2: "audio", 17: "subtitle"}.get(item.get("track_type"), "other")
    return item


def _parse_tracks(data: bytes) -> dict[str, Any]:
    element_id, start, end, _ = _element(data, 0)
    if element_id != TRACKS_ID:
        raise EBMLParseError("range at SeekPosition does not contain a Tracks element")
    result = {"video": [], "audio": [], "subtitles": []}
    for entry_id, estart, eend in _children(data, start, end):
        if entry_id != TRACK_ENTRY_ID:
            continue
        track = _track(data, estart, eend)
        target = {"video": "video", "audio": "audio", "subtitle": "subtitles"}.get(track["kind"])
        if target:
            result[target].append(track)
    return result


def _locate_tracks_seek_position(prefix: bytes) -> int | None:
    """Return absolute file offset of Tracks using Segment-relative SeekPosition."""
    if not prefix.startswith(EBML_ID):
        return None
    pos = 0
    while pos < len(prefix):
        element_id, payload, size, unknown = _header(prefix, pos)
        if element_id == SEGMENT_ID:
            segment_start = payload
            segment_end = len(prefix) if unknown else min(len(prefix), payload + size)
            child = segment_start
            while child < segment_end:
                child_id, child_payload, child_size, child_unknown = _header(prefix, child)
                child_end = segment_end if child_unknown else child_payload + child_size
                if child_end > len(prefix):
                    # SeekHead itself must be wholly inside the bounded prefix.
                    if child_id == SEEK_HEAD_ID:
                        raise EBMLParseError("SeekHead extends beyond bounded prefix")
                    break
                if child_id == SEEK_HEAD_ID:
                    for seek_id, seek_payload, seek_end in _children(prefix, child_payload, child_end):
                        if seek_id != SEEK_ID:
                            continue
                        target_id = None
                        target_pos = None
                        for field_id, field_start, field_end in _children(prefix, seek_payload, seek_end):
                            if field_id == SEEK_TARGET_ID:
                                target_id = prefix[field_start:field_end]
                            elif field_id == SEEK_POSITION_ID:
                                target_pos = _uint(prefix[field_start:field_end])
                        if target_id == TRACKS_ID and target_pos is not None:
                            return segment_start + target_pos
                    return None
                child = child_end
            return None
        end = payload + size
        if unknown or end > len(prefix):
            return None
        pos = end
    return None


def locate_tracks_seek_position(prefix: bytes) -> int | None:
    """Return a SeekHead Tracks offset, or None when the bounded prefix is insufficient."""
    try:
        return _locate_tracks_seek_position(prefix)
    except EBMLParseError:
        # A truncated/malformed SeekHead is an inconclusive probe, not a server error.
        return None


def probe_matroska(prefix: bytes, *, max_bytes: int = 8 * 1024 * 1024,
                   tracks_data: bytes | None = None, total_probe_bytes: int | None = None,
                   seek_offset: int | None = None, fallback_reason: str | None = None) -> dict[str, Any]:
    """Parse metadata from a bounded prefix and optional bounded Tracks range."""
    if not isinstance(prefix, bytes):
        raise TypeError("prefix must be bytes")
    if max_bytes < 1:
        raise ValueError("max_bytes must be positive")
    data = prefix[:max_bytes]
    result: dict[str, Any] = {
        "container": None, "video": [], "audio": [], "subtitles": [],
        "probe_bytes": total_probe_bytes if total_probe_bytes is not None else len(data),
        "probe_limit_bytes": max_bytes, "complete": False,
        "tracks_found": False, "seek_offset": seek_offset,
    }
    if not data.startswith(EBML_ID):
        result["error"] = "Not an EBML/Matroska or WebM file (EBML signature missing)"
        return result
    result["container"] = "Matroska/WebM (EBML)"
    try:
        if tracks_data is not None:
            result.update(_parse_tracks(tracks_data))
            result["tracks_found"] = True
            result["complete"] = True
        else:
            # Support files whose Segment and Tracks are already within the prefix.
            pos = 0
            while pos < len(data):
                element_id, payload, size, unknown = _header(data, pos)
                end = len(data) if unknown else payload + size
                if element_id == SEGMENT_ID:
                    segment_end = len(data) if unknown else min(len(data), end)
                    child = payload
                    while child < segment_end:
                        child_id, child_payload, child_size, child_unknown = _header(data, child)
                        child_end = segment_end if child_unknown else child_payload + child_size
                        if child_end > len(data):
                            break
                        if child_id == TRACKS_ID:
                            result.update(_parse_tracks(data[child:child_end]))
                            result["tracks_found"] = True
                            result["complete"] = True
                            break
                        child = child_end
                    break
                if unknown or end > len(data):
                    break
                pos = end
    except (EBMLParseError, ValueError) as error:
        result["parse_warning"] = str(error)
    if not result["tracks_found"] and fallback_reason:
        result["parse_warning"] = fallback_reason
    elif not result["tracks_found"] and "parse_warning" not in result:
        result["parse_warning"] = "Tracks element not found in bounded probe"
    return result
