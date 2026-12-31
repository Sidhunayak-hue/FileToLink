"""Cross-client stream recovery must resume at the exact byte offset."""

import asyncio
from types import SimpleNamespace

import pytest
from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer

from Thunder.bot import multi_clients, work_loads
from Thunder.server import stream_routes as sr

FILE_SIZE = 64 * 1024
CHUNK = 16 * 1024


class FakeStreamer:
    def __init__(self, *, byte=b"x", fail_after=None):
        self.byte = byte
        self.fail_after = fail_after
        self.closed = False
        self.get_message_calls = 0
        self.message = SimpleNamespace(id=1)

    async def get_message(self, message_id, budget=None):
        self.get_message_calls += 1
        assert message_id == 1
        return self.message

    def get_file_info_sync(self, message):
        return {
            "message_id": message.id,
            "file_size": FILE_SIZE,
            "file_name": "resume-test.bin",
            "mime_type": "application/octet-stream",
            "unique_id": "abcdef123456",
        }

    async def stream_file(self, media_ref, offset=0, limit=0, budget=None):
        try:
            for index in range(FILE_SIZE // CHUNK):
                if self.fail_after is not None and index == self.fail_after:
                    raise OSError("simulated Telegram transport failure")
                yield self.byte * CHUNK
        finally:
            self.closed = True


async def test_midstream_failure_resumes_on_another_client_without_duplicate_bytes(monkeypatch):
    monkeypatch.setattr(sr.Var, "MAX_CONCURRENT_STREAMS_TOTAL", 0)
    monkeypatch.setattr(sr, "parse_media_request", lambda _path: (1, "abcdef"))

    first = FakeStreamer(byte=b"x", fail_after=2)
    second = FakeStreamer(byte=b"y")
    streamers = {0: first, 1: second}
    monkeypatch.setattr(sr, "get_streamer", lambda client_id: streamers[client_id])

    multi_clients.clear()
    work_loads.clear()
    sr.streamers.clear()
    sr.client_rest_until.clear()
    sr.reset_selection_state()
    multi_clients.update({0: object(), 1: object()})
    work_loads.update({0: 0, 1: 0})

    app = web.Application()
    app.add_routes(sr.routes)
    client = TestClient(TestServer(app))
    await client.start_server()
    try:
        response = await client.get("/1")
        body = await asyncio.wait_for(response.read(), timeout=5)

        assert response.status == 200
        assert len(body) == FILE_SIZE
        assert body[: 2 * CHUNK] == b"x" * (2 * CHUNK)
        assert body[2 * CHUNK :] == b"y" * (2 * CHUNK)
        assert first.closed is True
        assert second.closed is True
        assert work_loads == {0: 0, 1: 0}
        assert sr._file_affinity[1] == 1
    finally:
        await client.close()
        multi_clients.clear()
        work_loads.clear()
        sr.streamers.clear()
        sr.client_rest_until.clear()
        sr.reset_selection_state()

async def test_midstream_recovery_is_bounded_when_all_clients_fail(monkeypatch):
    monkeypatch.setattr(sr.Var, "MAX_CONCURRENT_STREAMS_TOTAL", 0)
    monkeypatch.setattr(sr, "parse_media_request", lambda _path: (1, "abcdef"))

    first = FakeStreamer(byte=b"x", fail_after=2)
    second = FakeStreamer(byte=b"y", fail_after=0)
    third = FakeStreamer(byte=b"z", fail_after=0)
    fourth = FakeStreamer(byte=b"w", fail_after=0)
    streamers = {0: first, 1: second, 2: third, 3: fourth}
    monkeypatch.setattr(sr, "get_streamer", lambda client_id: streamers[client_id])

    multi_clients.clear()
    work_loads.clear()
    sr.reset_selection_state()
    multi_clients.update({0: object(), 1: object(), 2: object(), 3: object()})
    work_loads.update({0: 0, 1: 0, 2: 0, 3: 0})

    app = web.Application()
    app.add_routes(sr.routes)
    client = TestClient(TestServer(app))
    await client.start_server()
    try:
        response = await client.get("/1")
        try:
            await asyncio.wait_for(response.read(), timeout=3)
        except TimeoutError:
            pytest.fail("stream response stayed open after all recovery attempts were exhausted")
        except Exception:
            pass
        assert response.status == 200
        assert first.closed is True
        assert second.closed is True
        assert third.closed is True
        assert fourth.closed is False
        assert first.get_message_calls == 1
        assert second.get_message_calls == 1
        assert third.get_message_calls == 1
        assert fourth.get_message_calls == 0
        assert work_loads == {0: 0, 1: 0, 2: 0, 3: 0}
        assert sr.MAX_MIDSTREAM_RECOVERIES == 2
    finally:
        await client.close()
        multi_clients.clear()
        work_loads.clear()
        sr.reset_selection_state()

async def test_chunk_fetch_can_outlive_message_lookup_timeout(monkeypatch):
    """The route must not cancel ByteStreamer's longer chunk recovery window."""
    monkeypatch.setattr(sr.Var, "MAX_CONCURRENT_STREAMS_TOTAL", 0)
    monkeypatch.setattr(sr, "parse_media_request", lambda _path: (1, "abcdef"))
    monkeypatch.setattr(sr, "STREAM_CLIENT_STALL_TIMEOUT_SECONDS", 0.01)

    class DelayedFirstChunkStreamer(FakeStreamer):
        async def stream_file(self, media_ref, offset=0, limit=0, budget=None):
            await asyncio.sleep(0.03)
            async for chunk in super().stream_file(media_ref, offset, limit, budget):
                yield chunk

    streamer = DelayedFirstChunkStreamer()
    monkeypatch.setattr(sr, "get_streamer", lambda _client_id: streamer)

    multi_clients.clear()
    work_loads.clear()
    sr.reset_selection_state()
    multi_clients.update({0: object()})
    work_loads.update({0: 0})

    app = web.Application()
    app.add_routes(sr.routes)
    client = TestClient(TestServer(app))
    await client.start_server()
    try:
        response = await client.get("/1")
        body = await asyncio.wait_for(response.read(), timeout=3)

        assert response.status == 200
        assert len(body) == FILE_SIZE
        assert streamer.closed is True
        assert work_loads == {0: 0}
    finally:
        await client.close()
        multi_clients.clear()
        work_loads.clear()
        sr.reset_selection_state()
