"""Tests for cached MongoDB ban lookups and invalidation."""

from Thunder.utils.database import Database
from Thunder.utils.ttl_cache import TTLCache


class FakeBanCollection:
    def __init__(self):
        self.record = None
        self.find_calls = 0
        self.update_calls = 0
        self.delete_calls = 0
        self.fail_next_find = False

    async def find_one(self, query):
        self.find_calls += 1
        if self.fail_next_find:
            self.fail_next_find = False
            raise RuntimeError("temporary database failure")
        return self.record

    async def update_one(self, query, update, upsert=False):
        self.update_calls += 1
        self.record = update["$set"]

    async def delete_one(self, query):
        self.delete_calls += 1
        existed = self.record is not None
        self.record = None
        return type("DeleteResult", (), {"deleted_count": int(existed)})()


def make_db():
    database = Database.__new__(Database)
    database._ban_cache = TTLCache(60, 32)
    database._ban_generation = 0
    database.banned_users_col = FakeBanCollection()
    database.banned_channels_col = FakeBanCollection()
    return database


async def test_ban_lookup_is_cached_and_invalidated_after_ban_and_unban():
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


async def test_channel_ban_cache_is_invalidated():
    database = make_db()

    assert await database.is_channel_banned(-100123) is None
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


def test_explicit_uri_timeout_is_respected():
    from Thunder.utils.database import _uri_has_timeout_ms

    assert _uri_has_timeout_ms("mongodb://localhost/db?timeoutMS=15000")
    assert not _uri_has_timeout_ms("mongodb://localhost/db?retryWrites=true")


def test_database_client_uses_default_timeout_without_overriding_uri(monkeypatch):
    from types import SimpleNamespace

    import Thunder.utils.database as database_module

    captured = {}

    class FakeClient:
        def __init__(self, uri, *args, **kwargs):
            captured.update(kwargs)

        def __getitem__(self, name):
            return SimpleNamespace(**{
                field: object()
                for field in (
                    "users", "banned_users", "banned_channels", "tokens",
                    "authorized_users", "restart_message", "files",
                    "file_ingest_locks",
                )
            })

    monkeypatch.setattr(database_module, "AsyncMongoClient", FakeClient)

    database_module.Database("mongodb://localhost/test", "test")
    assert captured["timeoutMS"] == 8000

    captured.clear()
    database_module.Database("mongodb://localhost/test?timeoutMS=15000", "test")
    assert "timeoutMS" not in captured
