"""The owner restart command requests normal shutdown before exec."""

from types import SimpleNamespace

import pytest

from Thunder.bot.plugins import admin
from Thunder.utils import restart
from Thunder.utils.messages import MSG_ERROR_GENERIC


@pytest.fixture
def restart_handler(monkeypatch):
    replies = []
    stored = []

    async def reply(_message, *, text):
        replies.append(text)
        return SimpleNamespace(id=77)

    async def add(message_id, chat_id):
        stored.append((message_id, chat_id))

    async def delete(message_id):
        stored[:] = [item for item in stored if item[0] != message_id]

    monkeypatch.setattr(admin, "reply", reply)
    monkeypatch.setattr(admin.db, "add_restart_message", add)
    monkeypatch.setattr(admin.db, "delete_restart_message", delete)
    monkeypatch.setattr(restart, "_stop", None)
    monkeypatch.setattr(restart, "_requested", False)
    return replies, stored


@pytest.mark.asyncio
async def test_restart_requests_shutdown_and_persists_completion_message(monkeypatch, restart_handler):
    replies, stored = restart_handler
    stopped = []
    monkeypatch.setattr(restart.os, "execv", lambda *_args: pytest.fail("exec before cleanup"))
    restart.arm(lambda: stopped.append(True))

    await admin.restart_bot(None, SimpleNamespace(chat=SimpleNamespace(id=123)))

    assert stopped == [True]
    assert restart.restart_requested()
    assert stored == [(77, 123)]
    assert MSG_ERROR_GENERIC not in replies


@pytest.mark.asyncio
async def test_restart_without_running_service_reports_error_and_removes_pending_message(restart_handler):
    replies, stored = restart_handler

    await admin.restart_bot(None, SimpleNamespace(chat=SimpleNamespace(id=123)))

    assert replies[-1] == MSG_ERROR_GENERIC
    assert stored == []
    assert not restart.restart_requested()
