"""Tests for bounded chunk caching and concurrent miss coalescing."""
import asyncio

import pytest

from Thunder.utils.chunk_cache import ChunkCache


async def test_concurrent_misses_share_one_loader():
    cache = ChunkCache()
    calls = 0
    gate = asyncio.Event()

    async def loader():
        nonlocal calls
        calls += 1
        await gate.wait()
        return b"chunk-data"

    first = asyncio.create_task(cache.get(("file", 0), loader))
    second = asyncio.create_task(cache.get(("file", 0), loader))
    await asyncio.sleep(0)
    gate.set()

    assert await first == b"chunk-data"
    assert await second == b"chunk-data"
    assert calls == 1
    assert cache.stats()["coalesced"] == 1


async def test_cache_hit_does_not_call_loader_again():
    cache = ChunkCache()

    async def loader():
        return b"cached"

    assert await cache.get(("file", 0), loader) == b"cached"

    async def should_not_run():
        raise AssertionError("cache hit unexpectedly called loader")

    assert await cache.get(("file", 0), should_not_run) == b"cached"
    assert cache.stats()["hits"] == 1


async def test_lru_eviction_keeps_memory_bounded():
    cache = ChunkCache(max_bytes=6)

    async def load(data):
        async def loader():
            return data
        return loader

    await cache.get(("file", 0), await load(b"aaa"))
    await cache.get(("file", 1), await load(b"bbb"))
    await cache.get(("file", 0), await load(b"unused"))
    await cache.get(("file", 2), await load(b"ccc"))

    assert cache.stats()["bytes"] == 6
    assert cache.stats()["entries"] == 2
    assert ("file", 0) in cache._items
    assert ("file", 1) not in cache._items


async def test_failed_loader_is_not_cached_and_can_retry():
    cache = ChunkCache()

    async def fail():
        raise RuntimeError("temporary Telegram failure")

    with pytest.raises(RuntimeError, match="temporary"):
        await cache.get(("file", 0), fail)

    async def retry():
        return b"ok"

    assert await cache.get(("file", 0), retry) == b"ok"
    assert cache.stats()["misses"] == 2
