"""Bounded in-memory Telegram chunk cache with in-flight request coalescing."""
import asyncio
from collections import OrderedDict
from collections.abc import Awaitable, Callable

from Thunder.server.exceptions import FileNotFound, StreamRetryable
from Thunder.utils.custom_dl import CHUNK_SIZE

MAX_CACHE_BYTES = 32 * 1024 * 1024


class ChunkCache:
    """Small LRU cache; concurrent misses for the same immutable file chunk share one fetch."""

    def __init__(self, max_bytes: int = MAX_CACHE_BYTES) -> None:
        self.max_bytes = max_bytes
        self._items: OrderedDict[tuple[str, int], bytes] = OrderedDict()
        self._inflight: dict[tuple[str, int], asyncio.Task[bytes]] = {}
        self._bytes = 0
        self.hits = 0
        self.misses = 0
        self.coalesced = 0

    async def get(self, key: tuple[str, int], loader: Callable[[], Awaitable[bytes]]) -> bytes:
        cached = self._items.get(key)
        if cached is not None:
            self._items.move_to_end(key)
            self.hits += 1
            return cached

        task = self._inflight.get(key)
        if task is None:
            self.misses += 1
            task = asyncio.create_task(self._load(key, loader))
            self._inflight[key] = task
        else:
            self.coalesced += 1

        return await asyncio.shield(task)

    async def _load(self, key: tuple[str, int], loader: Callable[[], Awaitable[bytes]]) -> bytes:
        try:
            payload = await loader()
            if payload and len(payload) <= self.max_bytes:
                previous = self._items.pop(key, None)
                if previous is not None:
                    self._bytes -= len(previous)
                self._items[key] = payload
                self._bytes += len(payload)
                while self._bytes > self.max_bytes and self._items:
                    _, evicted = self._items.popitem(last=False)
                    self._bytes -= len(evicted)
            return payload
        finally:
            self._inflight.pop(key, None)

    def stats(self) -> dict[str, int]:
        return {
            "hits": self.hits,
            "misses": self.misses,
            "coalesced": self.coalesced,
            "entries": len(self._items),
            "bytes": self._bytes,
            "max_bytes": self.max_bytes,
            "inflight": len(self._inflight),
        }


chunk_cache = ChunkCache()


async def get_cached_chunk(
    streamer,
    media_ref,
    unique_id: str,
    chunk_index: int,
    file_size: int,
    budget=None,
) -> bytes:
    """Fetch one aligned chunk once, then share it across matching HTTP range requests."""
    chunk_start = chunk_index * CHUNK_SIZE
    chunk_length = min(CHUNK_SIZE, file_size - chunk_start)
    if chunk_length <= 0:
        raise FileNotFound("Requested chunk is outside the file")

    async def load() -> bytes:
        parts = [
            part
            async for part in streamer.stream_file(
                media_ref,
                offset=chunk_start,
                limit=chunk_length,
                budget=budget,
            )
        ]
        payload = b"".join(parts)
        if len(payload) != chunk_length:
            raise StreamRetryable(2, "Telegram returned an incomplete video chunk")
        return payload

    return await chunk_cache.get((unique_id, chunk_index), load)


def get_chunk_cache_stats() -> dict[str, int]:
    return chunk_cache.stats()
