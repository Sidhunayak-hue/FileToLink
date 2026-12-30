"""Sticky per-file client selection and bounded affinity state."""

import time

import pytest

from Thunder.bot import multi_clients, work_loads
from Thunder.server import stream_routes as sr


@pytest.fixture
def client_pool(monkeypatch):
    monkeypatch.setattr(sr.Var, "MAX_CONCURRENT_STREAMS_TOTAL", 0)
    multi_clients.clear()
    work_loads.clear()
    sr.streamers.clear()
    sr.client_rest_until.clear()
    sr.reset_selection_state()
    for client_id in range(3):
        multi_clients[client_id] = object()
        work_loads[client_id] = 0
    monkeypatch.setattr(sr, "get_streamer", lambda _client_id: object())
    yield
    multi_clients.clear()
    work_loads.clear()
    sr.streamers.clear()
    sr.client_rest_until.clear()
    sr.reset_selection_state()


def test_repeat_requests_prefer_the_warm_client_within_load_slack(client_pool):
    first, _ = sr.select_optimal_client(affinity_key=100)
    assert first == 0

    work_loads[first] += 1
    second, _ = sr.select_optimal_client(affinity_key=100)

    assert second == first


def test_affinity_yields_when_the_warm_client_is_materially_busier(client_pool):
    first, _ = sr.select_optimal_client(affinity_key=100)
    work_loads[first] += 2

    second, _ = sr.select_optimal_client(affinity_key=100)

    assert second != first
    assert sr._file_affinity[100] == second


def test_resting_client_is_not_selected_for_its_affinity(client_pool):
    first, _ = sr.select_optimal_client(affinity_key=100)
    sr.client_rest_until[first] = time.monotonic() + 60

    second, _ = sr.select_optimal_client(affinity_key=100)

    assert second != first
    assert sr._file_affinity[100] == second


def test_removed_client_drops_its_file_affinities(client_pool):
    first, _ = sr.select_optimal_client(affinity_key=100)
    sr._remember_affinity(200, first)

    sr.forget_client(first)

    assert 100 not in sr._file_affinity
    assert 200 not in sr._file_affinity


def test_affinity_cache_is_bounded_and_resettable(client_pool, monkeypatch):
    monkeypatch.setattr(sr, "MAX_AFFINITY_ENTRIES", 2)
    for key in (1, 2, 3):
        sr.select_optimal_client(affinity_key=key)

    assert list(sr._file_affinity) == [2, 3]
    sr.reset_selection_state()
    assert not sr._file_affinity


def test_slot_release_does_not_decrement_a_replacement_client(client_pool):
    lease = sr._ClientLease(999)
    client_id = lease.client_id
    assert client_id is not None
    original_client = multi_clients[client_id]
    work_loads[client_id] = 5

    multi_clients[client_id] = object()
    lease.release()

    assert multi_clients[client_id] is not original_client
    assert work_loads[client_id] == 5


def test_get_streamer_recreates_streamer_when_client_is_replaced(monkeypatch):
    class FakeByteStreamer:
        def __init__(self, client):
            self.client = client

    multi_clients.clear()
    sr.streamers.clear()
    monkeypatch.setattr(sr, "ByteStreamer", FakeByteStreamer)
    first_client = object()
    multi_clients[0] = first_client

    first_streamer = sr.get_streamer(0)
    second_client = object()
    multi_clients[0] = second_client
    second_streamer = sr.get_streamer(0)

    assert first_streamer is not second_streamer
    assert second_streamer.client is second_client
    multi_clients.clear()
    sr.streamers.clear()
