"""Tests for cached ban lookups and immediate local invalidation."""

from Thunder.utils.database import Database
from Thunder.utils.ttl_cache import TTLCache


class FakeBanCollection:
    def __init__(self):
        self.record = None
        self.find_calls = 0
        self.fail_next_find = False

    async def find_one(self, query):
        self.find_calls += 1
        if self.fail_next_find:
            self.fail_next_find = False
            raise RuntimeError("temporary database failure")
        return self.record

    async def update_one(self, query, update, upsert=False):
        self.record = update["$set"]

    async def delete_one(self, query):
        existed = self.record is not None
        self.record = None
        return type("DeleteResult", (), {"deleted_count": int(existed)})()


def make_db():
    database = Database.__new__(Database)
    database._ban_cache = TTLCache(10, 32)
    database._ban_generation = 0
    setattr(database, "banned_users_col", FakeBanCollection())
    setattr(database, "banned_channels_col", FakeBanCollection())
    return database


async def test_user_ban_lookup_is_cached_and_invalidated():
    database = make_db()

    assert await database.is_user_banned(123) is None
    assert await database.is_user_banned(123) is None
    assert database.banned_users_col.find_calls == 1

    await database.add_banned_user(123, reason="test")
    assert (await database.is_user_banned(123))["user_id"] == 123
    assert database.banned_users_col.find_calls == 2

    assert await database.remove_banned_user(123) is True
    assert await database.is_user_banned(123) is None
    assert database.banned_users_col.find_calls == 3


async def test_channel_ban_lookup_is_cached_and_invalidated():
    database = make_db()

    assert await database.is_channel_banned(-100123) is None
    assert await database.is_channel_banned(-100123) is None
    assert database.banned_channels_col.find_calls == 1

    await database.add_banned_channel(-100123, reason="test")
    assert (await database.is_channel_banned(-100123))["channel_id"] == -100123
    assert await database.remove_banned_channel(-100123) is True
    assert await database.is_channel_banned(-100123) is None


async def test_failed_ban_lookup_is_not_cached():
    database = make_db()
    database.banned_users_col.fail_next_find = True

    assert await database.is_user_banned(456) is None
    assert await database.is_user_banned(456) is None
    assert database.banned_users_col.find_calls == 2


async def test_user_and_channel_ids_have_separate_cache_keys():
    database = make_db()
    database.banned_users_col.record = {"user_id": 123}
    database.banned_channels_col.record = {"channel_id": 123}

    assert (await database.is_user_banned(123))["user_id"] == 123
    assert (await database.is_channel_banned(123))["channel_id"] == 123
    assert database.banned_users_col.find_calls == 1
    assert database.banned_channels_col.find_calls == 1
