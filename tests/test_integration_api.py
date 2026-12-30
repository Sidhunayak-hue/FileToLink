"""ThunderF2L integration endpoint authentication and canonical link flow."""

from types import SimpleNamespace
from unittest.mock import AsyncMock

from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer

from Thunder.server import stream_routes as sr
from Thunder.vars import Var


async def make_client():
    app = web.Application()
    app.add_routes(sr.routes)
    return TestClient(TestServer(app))


async def test_integration_stream_link_requires_api_key(monkeypatch):
    monkeypatch.setattr(Var, "INTEGRATION_API_KEY", "integration-secret")
    client = await make_client()
    async with client:
        response = await client.post(
            "/api/v1/stream-link",
            json={"source_chat_id": -100123, "source_message_id": 42},
        )
    assert response.status == 401


async def test_integration_stream_link_creates_canonical_link(monkeypatch):
    monkeypatch.setattr(Var, "INTEGRATION_API_KEY", "integration-secret")
    source_message = SimpleNamespace(empty=False)
    fake_bot = SimpleNamespace(get_messages=AsyncMock(return_value=source_message))
    monkeypatch.setattr(sr, "StreamBot", fake_bot)
    monkeypatch.setattr(sr, "get_media", lambda _message: object())

    record = {
        "file_name": "sample.mp4",
        "file_size": 1024,
        "public_hash": "a" * sr.PUBLIC_HASH_LENGTH,
    }
    create_file = AsyncMock(return_value=(record, None, False))
    make_links = AsyncMock(return_value={
        "stream_link": "https://example.test/w/token/sample.mp4",
        "media_name": "sample.mp4",
        "media_size": "1.00 KB",
    })
    monkeypatch.setattr(sr, "get_or_create_canonical_file", create_file)
    monkeypatch.setattr(sr, "gen_canonical_links", make_links)

    client = await make_client()
    async with client:
        response = await client.post(
            "/api/v1/stream-link",
            json={"source_chat_id": -100123, "source_message_id": 42},
            headers={"X-API-Key": "integration-secret"},
        )
        payload = await response.json()

    assert response.status == 200
    assert payload == {
        "success": True,
        "stream_link": "https://example.test/w/token/sample.mp4",
        "file_name": "sample.mp4",
        "file_size": "1.00 KB",
        "reused": False,
    }
    fake_bot.get_messages.assert_awaited_once_with(-100123, 42)
    create_file.assert_awaited_once()
    make_links.assert_awaited_once_with(
        file_name="sample.mp4",
        file_size=1024,
        public_hash="a" * sr.PUBLIC_HASH_LENGTH,
        shortener=False,
    )
