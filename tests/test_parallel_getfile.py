"""Tests for ordered, bounded Telegram upload.GetFile streaming."""
import asyncio
import inspect
from typing import cast

from pyrogram import raw
from pyrogram.client import Client
from pyrogram.errors import FloodWait
from pyrogram.session.session import Session

from Thunder.utils import flood_wait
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

    async def fake_sleep(delay):
        sleeps.append(delay)

    monkeypatch.setattr(flood_wait.asyncio, "sleep", fake_sleep)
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
