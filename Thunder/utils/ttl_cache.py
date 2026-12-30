"""Bounded least-recently-used cache with fixed entry expiry."""

import time
from collections import OrderedDict
from enum import Enum
from typing import Generic, TypeVar

K = TypeVar("K")
V = TypeVar("V")
D = TypeVar("D")


class _Missing(Enum):
    VALUE = 0


MISSING = _Missing.VALUE


class TTLCache(Generic[K, V]):
    """Small synchronous cache; operations contain no awaits and are atomic per event loop."""

    __slots__ = ("ttl", "max_items", "_items")

    def __init__(self, ttl: float, max_items: int) -> None:
        if ttl <= 0:
            raise ValueError("ttl must be positive")
        if max_items <= 0:
            raise ValueError("max_items must be positive")
        self.ttl = ttl
        self.max_items = max_items
        self._items: OrderedDict[K, tuple[float, V]] = OrderedDict()

    def __contains__(self, key: K) -> bool:
        return self.get(key, MISSING) is not MISSING

    def get(self, key: K, default: D) -> V | D:
        entry = self._items.get(key)
        if entry is None:
            return default
        expires_at, value = entry
        if time.monotonic() >= expires_at:
            del self._items[key]
            return default
        self._items.move_to_end(key)
        return value

    def set(self, key: K, value: V) -> None:
        self._items[key] = (time.monotonic() + self.ttl, value)
        self._items.move_to_end(key)
        while len(self._items) > self.max_items:
            self._items.popitem(last=False)

    def pop(self, key: K) -> None:
        self._items.pop(key, None)

    def clear(self) -> None:
        self._items.clear()
