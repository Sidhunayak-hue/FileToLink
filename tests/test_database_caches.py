"""Database lookup caches are bounded and invalidated by mutations."""

import asyncio
from types import SimpleNamespace
from typing import Any, cast

from Thunder.utils.database import Database, TTLCache


class FakeCollection:
    def __init__(self, record=None):
        self.record = record
        self.find_calls = 0

    async def find_one(self, *_args, **_kwargs):
        self.find_calls += 1
        return self.record

    async def update_one(self, *_args, **_kwargs):
        return SimpleNamespace(upserted_id=None)

    async def delete_one(self, *_args, **_kwargs):
        return SimpleNamespace(deleted_count=1)


def make_db():
    db = Database.__new__(Database)
    db.col = cast(Any, FakeCollection({"_id": 1}))
    db.banned_users_col = cast(Any, FakeCollection(None))
    db.banned_channels_col = cast(Any, FakeCollection(None))
    db._known_users = TTLCache(60, 100)
    db._known_users_generation = 0
    db._ban_cache = TTLCache(60, 100)
    db._ban_generation = 0
    return db


def test_user_existence_cache_avoids_repeated_database_reads():
    async def run():
        db = make_db()
        assert await db.is_user_exist(42) is True
        assert await db.is_user_exist(42) is True
        assert db.col.find_calls == 1
    asyncio.run(run())


def test_user_delete_invalidates_existence_cache():
    async def run():
        db = make_db()
        assert await db.is_user_exist(42) is True
        await db.delete_user(42)
        db.col.record = None
        assert await db.is_user_exist(42) is False
        assert db.col.find_calls == 2
    asyncio.run(run())


def test_negative_ban_lookup_is_cached_and_mutation_invalidates():
    async def run():
        db = make_db()
        assert await db.is_user_banned(42) is None
        assert await db.is_user_banned(42) is None
        assert db.banned_users_col.find_calls == 1
        await db.add_banned_user(42)
        db.banned_users_col.record = {"user_id": 42}
        assert await db.is_user_banned(42) == {"user_id": 42}
        assert db.banned_users_col.find_calls == 2
    asyncio.run(run())


def test_ban_lookup_errors_propagate_instead_of_being_cached_as_unbanned():
    async def run():
        db = make_db()

        async def fail(*_args, **_kwargs):
            raise RuntimeError("database unavailable")

        db.banned_users_col.find_one = fail
        try:
            await db.is_user_banned(42)
        except RuntimeError:
            pass
        else:
            raise AssertionError("database error was swallowed")
    asyncio.run(run())

def test_user_and_channel_bans_with_same_numeric_id_do_not_collide():
    async def run():
        db = make_db()
        db.banned_users_col.record = {"user_id": 42}
        db.banned_channels_col.record = {"channel_id": 42}

        assert await db.is_user_banned(42) == {"user_id": 42}
        assert await db.is_channel_banned(42) == {"channel_id": 42}
        assert db.banned_users_col.find_calls == 1
        assert db.banned_channels_col.find_calls == 1
    asyncio.run(run())
