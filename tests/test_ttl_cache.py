"""Unit tests for the bounded TTL cache."""

from Thunder.utils import ttl_cache


def test_cache_expires_entries(monkeypatch):
    now = [10.0]
    monkeypatch.setattr(ttl_cache.time, "monotonic", lambda: now[0])
    cache = ttl_cache.TTLCache[str, str](ttl=5, max_items=2)
    cache.set("a", "value")

    assert cache.get("a", None) == "value"
    now[0] = 15.0
    assert cache.get("a", "missing") == "missing"


def test_cache_lru_evicts_oldest_and_stores_none(monkeypatch):
    now = [0.0]
    monkeypatch.setattr(ttl_cache.time, "monotonic", lambda: now[0])
    cache = ttl_cache.TTLCache[str, str | None](ttl=60, max_items=2)
    cache.set("a", "A")
    cache.set("b", None)

    assert cache.get("b", ttl_cache.MISSING) is None
    cache.set("c", "C")

    assert cache.get("a", ttl_cache.MISSING) is ttl_cache.MISSING
    assert cache.get("b", ttl_cache.MISSING) is None
    assert cache.get("c", ttl_cache.MISSING) == "C"


def test_cache_pop_and_clear():
    cache = ttl_cache.TTLCache[int, int](ttl=60, max_items=3)
    cache.set(1, 1)
    cache.pop(1)
    assert 1 not in cache
    cache.set(2, 2)
    cache.clear()
    assert 2 not in cache
