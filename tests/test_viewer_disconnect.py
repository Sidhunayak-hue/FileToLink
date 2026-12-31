"""Viewer disconnects should not be reported as Telegram stream failures."""

import pytest

from Thunder.bot import multi_clients, work_loads
from Thunder.server import stream_routes as sr


async def test_viewer_disconnect_before_headers_is_not_logged_as_stream_failure(monkeypatch, caplog):
    from aiohttp.client_exceptions import ClientConnectionResetError

    multi_clients.clear()
    work_loads.clear()
    sr.streamers.clear()
    sr.client_rest_until.clear()
    sr.reset_selection_state()
    multi_clients[0] = object()
    work_loads[0] = 0

    async def disconnected(_lease):
        raise ClientConnectionResetError("Cannot write to closing transport")

    request = {}
    try:
        with caplog.at_level("ERROR", logger=sr.logger.name):
            response = await sr._deliver_media(request, "canonical", disconnected)
        assert response.status == 499
        assert not caplog.records
        assert work_loads == {0: 0}
    finally:
        multi_clients.clear()
        work_loads.clear()
        sr.streamers.clear()
        sr.client_rest_until.clear()
        sr.reset_selection_state()
