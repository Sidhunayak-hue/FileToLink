"""Slot conservation and truncation behaviour of the download routes.

Runs a real aiohttp server on localhost and drives it with a real client, so
the assertions cover the path a user actually takes rather than a mock of it.
"""
import asyncio
from types import SimpleNamespace
from typing import Any

import aiohttp
import pytest
from aiohttp import web

from Thunder.bot import multi_clients, work_loads
from Thunder.server import stream_routes as sr
from Thunder.server.exceptions import FileNotFound, StreamRetryable, StreamThrottled
from Thunder.utils.flood_wait import FloodBudget

FILE_SIZE = 64 * 1024
CHUNK = 16 * 1024


class FakeStreamer:
    """Stands in for ByteStreamer using the same get_message/get_file_info_sync/stream_file contract."""

    def __init__(self, mode="ok"):
        self.mode = mode
        self.closed = False
        self.yielded = 0
        self.get_message_calls = []
        self.stream_calls = []
        self.message = SimpleNamespace(id=1)

    async def get_message(self, message_id, budget=None):
        self.get_message_calls.append((message_id, budget))
        if self.mode == "throttled_fetch":
            raise StreamThrottled(240)
        if self.mode == "fail_info":
            raise RuntimeError("metadata fetch failed")
        return self.message

    def get_file_info_sync(self, message):
        return {
            "message_id": getattr(message, "id", 1),
            "file_size": FILE_SIZE,
            "mime_type": "application/octet-stream",
            "file_unique_id": "abcdef123456",
        }

    async def stream_file(self, media_ref, offset=0, limit=0, budget=None):
        self.stream_calls.append((media_ref, offset, limit, budget))
        try:
            if self.mode == "throttled_stream_start":
                raise StreamThrottled(240)
            if self.mode == "stale_stream_start":
                raise StreamRetryable(1.6, "Telegram file reference kept expiring")
            if self.mode == "missing_stream_start":
                raise FileNotFound("Message 1 not found")
            if self.mode == "empty":
                return
            chunks = 2 if self.mode == "short" else FILE_SIZE // CHUNK
            for index in range(chunks):
                if self.mode == "fail_mid" and index == 2:
                    raise RuntimeError("transport failed mid-stream")
                if self.mode == "throttled_mid" and index == 1:
                    raise StreamThrottled(60)
                self.yielded += 1
                yield b"x" * CHUNK
        finally:
            self.closed = True


@pytest.fixture
async def server(monkeypatch):
    """Localhost app serving the real routes with a controllable streamer."""
    monkeypatch.setattr(sr, "parse_media_request", lambda path: (1, "abcdef"))
    monkeypatch.setattr(sr, "validate_public_hash", lambda h: "a" * 20)
    holder: dict[str, Any] = {
        "streamer": FakeStreamer(),
        "streamers": {0: FakeStreamer()},
        "canonical_record": {
            "canonical_message_id": 1,
            "file_size": FILE_SIZE,
            "mime_type": "application/octet-stream",
            "file_unique_id": "abcdef123456",
            "file_name": "video.mp4",
        },
    }

    async def fake_get_file_by_hash(secure_hash, raise_on_error=False):
        return holder["canonical_record"]

    monkeypatch.setattr(sr, "get_file_by_hash", fake_get_file_by_hash)
    monkeypatch.setattr(
        sr,
        "get_streamer",
        lambda client_id: (
            holder["streamer"] if client_id == 0 else holder["streamers"][client_id]
        ),
    )

    work_loads.clear()
    multi_clients.clear()
    sr.client_rest_until.clear()
    work_loads[0] = 0
    multi_clients[0] = object()

    app = web.Application()
    app.add_routes(sr.routes)
    runner = web.AppRunner(app, handler_cancellation=True, shutdown_timeout=5)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site.port

    yield f"http://127.0.0.1:{port}/1234567890abcdef", holder

    await runner.cleanup()
    sr.client_rest_until.clear()


async def wait_for_release():
    async def poll():
        # Handler cleanup mutates work_loads directly without a completion event.
        while work_loads.get(0, 0) != 0:  # noqa: ASYNC110
            await asyncio.sleep(0.02)

    await asyncio.wait_for(poll(), 8.0)


async def test_completed_download_releases_slot(server):
    base, holder = server
    async with aiohttp.ClientSession() as session:
        async with session.get(base) as response:
            body = await response.read()
            assert response.status == 200
    assert len(body) == FILE_SIZE
    await wait_for_release()
    streamer = holder["streamer"]
    assert len(streamer.get_message_calls) == 1, "media_delivery must fetch Message only once"
    assert streamer.stream_calls[0][0] is streamer.message
    assert isinstance(streamer.get_message_calls[0][1], FloodBudget)
    assert streamer.get_message_calls[0][1] is streamer.stream_calls[0][3]
    assert work_loads[0] == 0


async def test_head_releases_slot_and_propagates_fetch_errors(server):
    base, holder = server
    async with aiohttp.ClientSession() as session:
        async with session.head(base) as response:
            assert response.status == 200
        assert len(holder["streamer"].get_message_calls) == 1
        assert holder["streamer"].stream_calls == []

        holder["streamer"] = FakeStreamer("throttled_fetch")
        async with session.head(base) as response:
            assert response.status == 503
            assert response.headers["Retry-After"] == "240"
    await wait_for_release()
    assert work_loads[0] == 0


async def test_range_request_releases_slot(server):
    base, holder = server
    async with aiohttp.ClientSession() as session:
        async with session.get(base, headers={"Range": "bytes=100-199"}) as response:
            body = await response.read()
            assert response.status == 206
            assert response.headers["Content-Range"] == f"bytes 100-199/{FILE_SIZE}"
    assert len(body) == 100
    await wait_for_release()
    # The route stops pulling once content_length is satisfied.
    assert holder["streamer"].yielded == 1
    assert holder["streamer"].closed is True
    assert work_loads[0] == 0


@pytest.mark.parametrize(
    ("mode", "expected_retry_after"),
    [
        ("throttled_fetch", "240"),
        ("throttled_stream_start", "240"),
        ("stale_stream_start", "2"),
    ],
)
async def test_pre_payload_retryable_errors_return_503_with_retry_after(
    server, mode, expected_retry_after
):
    base, holder = server
    holder["streamer"] = FakeStreamer(mode)
    async with aiohttp.ClientSession() as session:
        async with session.get(base) as response:
            await response.read()
            assert response.status == 503
            assert response.headers["Retry-After"] == expected_retry_after
    await wait_for_release()
    assert work_loads[0] == 0


async def test_canonical_route_behaviours_and_errors(server):
    base, holder = server
    root = base.rsplit("/", 1)[0]
    canonical = f"{root}/f/{'a' * 20}/video.mp4"

    holder["streamer"] = FakeStreamer("throttled_fetch")
    async with aiohttp.ClientSession() as session:
        async with session.head(canonical) as response:
            assert response.status == 200
        assert holder["streamer"].get_message_calls == []
        assert holder["streamer"].stream_calls == []

        holder["streamer"] = FakeStreamer("ok")
        async with session.get(canonical) as response:
            body = await response.read()
            assert response.status == 200
        assert len(body) == FILE_SIZE

        holder["streamer"] = FakeStreamer("throttled_stream_start")
        async with session.get(canonical) as response:
            await response.read()
            assert response.status == 503
            assert response.headers["Retry-After"] == "240"

        holder["streamer"] = FakeStreamer("stale_stream_start")
        async with session.get(canonical) as response:
            await response.read()
            assert response.status == 503
            assert 0 < int(response.headers["Retry-After"]) <= sr.CLIENT_REST_SECONDS

        # Each fake failure below is an independent scenario, not a cooldown continuation.
        sr.client_rest_until.clear()
        holder["streamer"] = FakeStreamer("missing_stream_start")
        async with session.get(canonical) as response:
            await response.read()
            assert response.status == 404

        holder["streamer"] = FakeStreamer("fail_mid")
        with pytest.raises(aiohttp.ClientPayloadError):
            async with session.get(canonical) as response:
                await response.read()

        holder["canonical_record"] = None
        async with session.get(canonical) as response:
            assert response.status == 404
    await wait_for_release()
    assert work_loads[0] == 0


async def test_zero_byte_stream_before_headers_returns_500_with_cors(server):
    base, holder = server
    holder["streamer"] = FakeStreamer("empty")
    async with aiohttp.ClientSession() as session:
        async with session.get(base) as response:
            await response.read()
            assert response.status == 500
            assert response.headers["Access-Control-Allow-Origin"] == "*"
    await wait_for_release()
    assert work_loads[0] == 0


async def test_mid_stream_throttle_aborts_and_releases_slot(server):
    base, holder = server
    holder["streamer"] = FakeStreamer("throttled_mid")
    async with aiohttp.ClientSession() as session:
        with pytest.raises(aiohttp.ClientPayloadError):
            async with session.get(base) as response:
                await response.read()
    await wait_for_release()
    assert work_loads[0] == 0


async def test_client_disconnect_releases_slot(server):
    """handler_cancellation turns a disconnect into CancelledError, which
    except-Exception never sees; the slot must still come back."""
    base, _ = server
    async with aiohttp.ClientSession() as session:
        response = await session.get(base)
        received = 0
        async for chunk in response.content.iter_chunked(CHUNK):
            received += len(chunk)
            if received >= 2 * CHUNK:
                break
        response.close()
    await wait_for_release()
    assert work_loads[0] == 0


async def test_short_transfer_aborts_and_releases_slot(server):
    """Content-Length is already promised, so ending early must abort rather
    than leave the client waiting for bytes that never arrive."""
    base, holder = server
    holder["streamer"] = FakeStreamer("short")
    async with aiohttp.ClientSession() as session:
        with pytest.raises(aiohttp.ClientPayloadError):
            async with session.get(base) as response:
                await response.read()
    await wait_for_release()
    assert work_loads[0] == 0


async def test_mid_stream_failure_aborts_and_releases_slot(server):
    base, holder = server
    holder["streamer"] = FakeStreamer("fail_mid")
    async with aiohttp.ClientSession() as session:
        with pytest.raises(aiohttp.ClientPayloadError):
            async with session.get(base) as response:
                await response.read()
    await wait_for_release()
    assert work_loads[0] == 0


async def test_metadata_failure_returns_500_and_releases_slot(server):
    """Failure before the headers are sent can still become a real response."""
    base, holder = server
    holder["streamer"] = FakeStreamer("fail_info")
    async with aiohttp.ClientSession() as session:
        async with session.get(base) as response:
            assert response.status == 500
    await wait_for_release()
    assert work_loads[0] == 0


async def test_capacity_limit_does_not_touch_counter(server):
    base, _ = server
    work_loads[0] = sr.MAX_CONCURRENT_PER_CLIENT
    async with aiohttp.ClientSession() as session:
        async with session.get(base) as response:
            assert response.status == 503
    assert work_loads[0] == sr.MAX_CONCURRENT_PER_CLIENT



async def test_pre_payload_failure_fails_over_to_another_telegram_client(server):
    base, holder = server
    first = FakeStreamer("stale_stream_start")
    second = FakeStreamer("ok")
    holder["streamer"] = first
    holder["streamers"] = {1: second}
    multi_clients[1] = object()
    work_loads[1] = 0
    holder["streamer"] = first

    async with aiohttp.ClientSession() as session:
        async with session.get(base) as response:
            body = await response.read()
            assert response.status == 200
            assert len(body) == FILE_SIZE

    await wait_for_release()
    assert first.closed is True
    assert second.closed is True
    assert work_loads[0] == 0
    assert work_loads[1] == 0
    assert 0 in sr.client_rest_until


async def test_mid_stream_failure_resumes_on_another_client(server):
    base, holder = server
    first = FakeStreamer("throttled_mid")
    second = FakeStreamer("ok")
    holder["streamer"] = first
    holder["streamers"] = {1: second}
    multi_clients[1] = object()
    work_loads[1] = 0

    async with aiohttp.ClientSession() as session:
        async with session.get(base) as response:
            body = await response.read()
            assert response.status == 200
            assert len(body) == FILE_SIZE

    await wait_for_release()
    assert first.closed is True
    assert second.closed is True
    assert second.stream_calls[0][1] == CHUNK
    assert second.stream_calls[0][2] == FILE_SIZE - CHUNK
    assert 0 in sr.client_rest_until
    assert work_loads[0] == 0
    assert work_loads[1] == 0



async def test_media_etag_conditional_get_returns_304_without_streaming(server):
    base, holder = server
    async with aiohttp.ClientSession() as session:
        async with session.get(base) as response:
            await response.read()
            assert response.status == 200
            etag = response.headers["ETag"]
        assert etag.startswith('"')
        assert etag.endswith('"')

        holder["streamer"] = FakeStreamer()
        async with session.get(base, headers={"If-None-Match": f"W/{etag}"}) as response:
            body = await response.read()
            assert response.status == 304
            assert body == b""
            assert response.headers["ETag"] == etag
    assert holder["streamer"].stream_calls == []
    await wait_for_release()


async def test_if_range_controls_partial_response(server):
    base, _holder = server
    async with aiohttp.ClientSession() as session:
        async with session.get(base) as response:
            await response.read()
            etag = response.headers["ETag"]

        async with session.get(
            base, headers={"Range": "bytes=100-199", "If-Range": etag}
        ) as response:
            body = await response.read()
            assert response.status == 206
            assert len(body) == 100

        async with session.get(
            base, headers={"Range": "bytes=100-199", "If-Range": '"stale-validator"'}
        ) as response:
            body = await response.read()
            assert response.status == 200
            assert len(body) == FILE_SIZE
    await wait_for_release()


async def test_head_ignores_range_and_returns_full_representation(server):
    base, holder = server
    async with aiohttp.ClientSession() as session:
        async with session.head(base, headers={"Range": "bytes=100-199"}) as response:
            assert response.status == 200
            assert response.headers["Content-Length"] == str(FILE_SIZE)
            assert "Content-Range" not in response.headers
            assert response.headers.get("ETag")
    assert holder["streamer"].stream_calls == []
    await wait_for_release()
