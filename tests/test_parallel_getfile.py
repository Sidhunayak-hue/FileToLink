"""Tests for ordered, bounded Telegram upload.GetFile streaming."""
import asyncio
import inspect
from typing import cast

from pyrogram import raw
from pyrogram.client import Client
from pyrogram.errors import FloodWait
from pyrogram.session.session import Session

from Thunder.utils import custom_dl
from Thunder.utils.custom_dl import CHUNK_SIZE, STREAM_MAX_ACTIVE_FETCHES, ByteStreamer

MB = 1024 * 1024
TOTAL_CHUNKS = 5


def raw_channel_message(message_id: int = 42) -> raw.types.messages.ChannelMessages:
    message = raw.types.Message(
        id=message_id,
        date=1700000000,
        peer_id=raw.types.PeerChannel(channel_id=1963752582),
        message="",
        entities=[],
        restriction_reason=[],
        media=raw.types.MessageMediaDocument(
            document=raw.types.Document(
                id=100,
                access_hash=200,
                file_reference=b"parallel-test-ref",
                date=1700000000,
                mime_type="application/octet-stream",
                size=TOTAL_CHUNKS * CHUNK_SIZE,
                dc_id=2,
                attributes=[raw.types.DocumentAttributeFilename(file_name="parallel.bin")],
            )
        ),
    )
    return raw.types.messages.ChannelMessages(
        pts=1,
        count=1,
        messages=[message],
        chats=[
            raw.types.Channel(
                id=1963752582,
                title="BIN",
                photo=raw.types.ChatPhotoEmpty(),
                date=1700000000,
                usernames=[],
                restriction_reason=[],
            )
        ],
        topics=[],
        users=[],
    )


class FakeMediaSession:
    def __init__(self):
        self.offsets = []
        self.active = 0
        self.max_active = 0
        self.flood_offsets = {CHUNK_SIZE}
        self.flooded = set()
        self.block_offset = None
        self.block_started = asyncio.Event()
        self.cancelled = asyncio.Event()
        self.unsupported = False

    async def invoke(self, rpc, sleep_threshold=None):
        assert isinstance(rpc, raw.functions.upload.GetFile)
        assert sleep_threshold == 0
        offset = rpc.offset
        self.offsets.append(offset)
        self.active += 1
        self.max_active = max(self.max_active, self.active)
        try:
            if self.block_offset == offset:
                self.block_started.set()
                try:
                    await asyncio.Future()
                except asyncio.CancelledError:
                    self.cancelled.set()
                    raise
            await asyncio.sleep(0.02 if offset == 0 else 0.005)
            if offset in self.flood_offsets and offset not in self.flooded:
                self.flooded.add(offset)
                raise FloodWait(value=1)
            if self.unsupported:
                return object()
            index = offset // CHUNK_SIZE
            return raw.types.upload.File(
                type=raw.types.storage.FileUnknown(),
                mtime=0,
                bytes=bytes([index]) * CHUNK_SIZE,
            )
        finally:
            self.active -= 1


class DirectClient:
    me = None
    is_bot = True

    def __init__(self):
        self.session = FakeMediaSession()
        self.message_cache = {}
        self.fallback_calls = []
        self.closed = False

    async def resolve_peer(self, _chat_id):
        return raw.types.InputPeerChannel(channel_id=1963752582, access_hash=12345)

    async def invoke(self, rpc, sleep_threshold=None):
        assert isinstance(rpc, raw.functions.channels.GetMessages)
        assert sleep_threshold == 0
        return raw_channel_message(rpc.id[0].id)

    async def get_session(self, dc_id, is_media=False):
        assert dc_id == 2
        assert is_media is True
        return self.session

    async def stream_media(self, _target, offset=0, limit=0):
        self.fallback_calls.append((offset, limit))
        try:
            yield b"fallback"
        finally:
            self.closed = True


def test_pinned_wzgram_exposes_the_required_media_session_api():
    assert callable(getattr(Client, "get_session", None))
    assert "sleep_threshold" in inspect.signature(Session.invoke).parameters


def make_streamer(client):
    return ByteStreamer(cast(Client, client))


async def test_parallel_getfile_yields_chunks_in_offset_order():
    client = DirectClient()
    chunks = [
        chunk async for chunk in make_streamer(client).stream_file(42)
    ]

    assert [chunk[0] for chunk in chunks] == list(range(TOTAL_CHUNKS))
    assert client.session.max_active >= 2
    assert client.session.max_active <= 8
    assert client.fallback_calls == []


async def test_getfile_semaphore_caps_requests_across_concurrent_streams():
    client = DirectClient()
    client.session.flood_offsets.clear()
    streamer = make_streamer(client)

    async def collect():
        return [chunk async for chunk in streamer.stream_file(42)]

    results = await asyncio.gather(*(collect() for _ in range(5)))

    assert all([chunk[0] for chunk in result] == list(range(TOTAL_CHUNKS)) for result in results)
    assert client.session.max_active <= STREAM_MAX_ACTIVE_FETCHES
    assert client.session.max_active == STREAM_MAX_ACTIVE_FETCHES


async def test_getfile_range_starts_at_correct_chunk_and_limits_fetches():
    client = DirectClient()
    streamer = make_streamer(client)

    chunks = [
        chunk async for chunk in streamer.stream_file(
            42, offset=MB + MB // 2, limit=2 * MB + MB // 2
        )
    ]

    assert [chunk[0] for chunk in chunks] == [1, 2, 3]
    assert set(client.session.offsets) == {MB, 2 * MB, 3 * MB}


async def test_getfile_floodwait_resumes_after_last_yielded_chunk(monkeypatch):
    sleeps = []

    async def fake_sleep(_error, *, seconds):
        sleeps.append(seconds)

    monkeypatch.setattr(custom_dl, "sleep_flood_wait", fake_sleep)
    client = DirectClient()

    chunks = [chunk async for chunk in make_streamer(client).stream_file(42)]

    assert [chunk[0] for chunk in chunks] == list(range(TOTAL_CHUNKS))
    assert sleeps == [1]
    assert client.session.offsets.count(MB) == 2


async def test_getfile_pending_requests_are_cancelled_when_viewer_closes():
    client = DirectClient()
    client.session.block_offset = MB
    stream = make_streamer(client).stream_file(42)

    first = await anext(stream)
    assert first[0] == 0
    await client.session.block_started.wait()
    await stream.aclose()

    assert client.session.cancelled.is_set()


async def test_unsupported_direct_response_falls_back_to_stream_media():
    client = DirectClient()
    client.session.unsupported = True

    chunks = [chunk async for chunk in make_streamer(client).stream_file(42)]

    assert chunks == [b"fallback"]
    assert client.fallback_calls == [(0, 0)]
    assert client.closed is True

async def test_read_prefix_never_reads_more_than_the_requested_limit():
    client = DirectClient()
    streamer = make_streamer(client)

    prefix = await streamer.read_prefix(
        await streamer.get_message(42), max_bytes=CHUNK_SIZE
    )

    assert len(prefix) == CHUNK_SIZE
    assert set(client.session.offsets) == {0}


def _ebml_element(element_id: bytes, payload: bytes) -> bytes:
    size = len(payload)
    if size < 127:
        size_bytes = bytes([0x80 | size])
    else:
        size_bytes = bytes([0x40 | (size >> 8), size & 0xFF])
    return element_id + size_bytes + payload


def test_matroska_probe_extracts_video_audio_and_subtitle_codec_ids():
    from Thunder.utils.media_probe import probe_matroska

    def text_element(element_id, value):
        return _ebml_element(element_id, value.encode())

    def uint_element(element_id, value):
        return _ebml_element(element_id, bytes([value]))

    video = _ebml_element(
        b"\xae",
        uint_element(b"\x83", 1) + text_element(b"\x86", "V_MPEGH/ISO/HEVC"),
    )
    audio = _ebml_element(
        b"\xae",
        uint_element(b"\x83", 2) + text_element(b"\x86", "A_AC3"),
    )
    subtitle = _ebml_element(
        b"\xae",
        uint_element(b"\x83", 17) + text_element(b"\x86", "S_TEXT/UTF8"),
    )
    tracks = _ebml_element(b"\x16\x54\xae\x6b", video + audio + subtitle)
    segment = _ebml_element(b"\x18\x53\x80\x67", tracks)
    parsed = probe_matroska(_ebml_element(b"\x1a\x45\xdf\xa3", b"") + segment)

    assert parsed["container"] == "Matroska/WebM (EBML)"
    assert parsed["video"][0]["codec_id"] == "V_MPEGH/ISO/HEVC"
    assert parsed["audio"][0]["codec_id"] == "A_AC3"
    assert parsed["subtitles"][0]["codec_id"] == "S_TEXT/UTF8"
    assert parsed["complete"] is True


def test_matroska_probe_respects_prefix_limit_and_reports_missing_tracks():
    from Thunder.utils.media_probe import probe_matroska

    parsed = probe_matroska(_ebml_element(b"\x1a\x45\xdf\xa3", b"") + b"\x00" * 200, max_bytes=16)

    assert parsed["probe_bytes"] == 16
    assert parsed["probe_limit_bytes"] == 16
    assert parsed["tracks_found"] is False


def _ebml_vint_size(value: int) -> bytes:
    if value < 127:
        return bytes([0x80 | value])
    if value < (1 << 14) - 1:
        return bytes([0x40 | (value >> 8), value & 0xFF])
    return bytes([0x10 | (value >> 24), (value >> 16) & 0xFF,
                  (value >> 8) & 0xFF, value & 0xFF])


def test_matroska_probe_uses_seekhead_for_tracks_beyond_initial_prefix():
    from Thunder.utils.media_probe import locate_tracks_seek_position, probe_matroska

    def text_element(element_id, value):
        return _ebml_element(element_id, value.encode())

    def uint_element(element_id, value):
        raw = value.to_bytes(max(1, (value.bit_length() + 7) // 8), "big")
        return _ebml_element(element_id, raw)

    track = _ebml_element(
        b"\\xae",
        uint_element(b"\\x83", 1) + text_element(b"\\x86", "V_MPEGH/ISO/HEVC"),
    )
    tracks = _ebml_element(b"\\x16\\x54\\xae\\x6b", track)
    # SeekPosition is relative to the first byte of Segment payload.
    void_payload_size = 8 * MB
    void_header = b"\\xec" + _ebml_vint_size(void_payload_size)
    seek_position = 0
    for _ in range(3):
        seek = _ebml_element(
            b"\\x4d\\xbb",
            _ebml_element(b"\\x53\\xab", b"\\x16\\x54\\xae\\x6b")
            + uint_element(b"\\x53\\xac", seek_position),
        )
        seek_head = _ebml_element(b"\\x11\\x4d\\x9b\\x74", seek)
        seek_position = len(seek_head) + len(void_header) + void_payload_size
    seek = _ebml_element(
        b"\\x4d\\xbb",
        _ebml_element(b"\\x53\\xab", b"\\x16\\x54\\xae\\x6b")
        + uint_element(b"\\x53\\xac", seek_position),
    )
    seek_head = _ebml_element(b"\\x11\\x4d\\x9b\\x74", seek)
    segment_payload = seek_head + void_header + (b"\\x00" * void_payload_size) + tracks
    segment = b"\\x18\\x53\\x80\\x67" + _ebml_vint_size(len(segment_payload)) + segment_payload
    file_bytes = _ebml_element(b"\\x1a\\x45\\xdf\\xa3", b"") + segment

    prefix = file_bytes[:8 * MB]
    absolute_tracks_offset = locate_tracks_seek_position(prefix)
    segment_payload_start = len(file_bytes) - len(segment_payload)
    assert absolute_tracks_offset == segment_payload_start + len(seek_head) + len(void_header) + void_payload_size

    ranged_tracks = file_bytes[absolute_tracks_offset:absolute_tracks_offset + 1024 * 1024]
    parsed = probe_matroska(
        prefix, max_bytes=16 * MB, tracks_data=ranged_tracks,
        total_probe_bytes=len(prefix) + len(ranged_tracks),
        seek_offset=absolute_tracks_offset,
    )
    assert parsed["tracks_found"] is True
    assert parsed["video"][0]["codec_id"] == "V_MPEGH/ISO/HEVC"
    assert parsed["probe_bytes"] <= 17 * MB


async def test_read_range_fetches_only_requested_offset_and_length():
    client = DirectClient()
    streamer = make_streamer(client)
    data = await streamer.read_range(
        await streamer.get_message(42), offset=2 * CHUNK_SIZE,
        length=CHUNK_SIZE, max_bytes=CHUNK_SIZE,
    )
    assert data == bytes([2]) * CHUNK_SIZE
    assert set(client.session.offsets) == {2 * CHUNK_SIZE}

    client.session.offsets.clear()
    unaligned = await streamer.read_range(
        await streamer.get_message(42), offset=2 * CHUNK_SIZE + 123,
        length=500, max_bytes=500,
    )
    assert unaligned == bytes([2]) * 500
    assert set(client.session.offsets) == {2 * CHUNK_SIZE}
