"""Process-wide stream admission limit."""

import pytest
from aiohttp import web

from Thunder.bot import work_loads
from Thunder.server import stream_routes
from Thunder.vars import Var


def test_global_stream_cap_returns_retryable_429(monkeypatch):
    monkeypatch.setattr(Var, "MAX_CONCURRENT_STREAMS_TOTAL", 1)
    work_loads.clear()
    work_loads[0] = 1

    with pytest.raises(web.HTTPTooManyRequests) as error:
        stream_routes.select_optimal_client()

    assert error.value.status == 429
    assert error.value.headers["Retry-After"] == str(stream_routes.OVERLOAD_RETRY_AFTER_SECONDS)
