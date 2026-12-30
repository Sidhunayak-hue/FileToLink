"""Distributed canonical-ingest leases must be released by their owner only."""

import datetime
from typing import Any, cast

from pymongo.errors import DuplicateKeyError

from Thunder.utils.database import Database


class FakeClaimCollection:
    def __init__(self):
        self.document = None

    async def insert_one(self, document):
        if self.document is not None:
            raise DuplicateKeyError("duplicate claim")
        self.document = dict(document)

    async def find_one_and_update(self, query, update, return_document=False):
        assert return_document is False
        if self.document is None:
            return None
        expires_at = self.document.get("expires_at")
        now = query["$or"][0]["expires_at"]["$lte"]
        if expires_at is not None and expires_at > now:
            return None
        self.document.update(update["$set"])
        return {"_id": self.document["_id"]}

    async def update_one(self, query, update):
        if (
            self.document is not None
            and self.document.get("_id") == query["_id"]
            and self.document.get("owner_token") == query["owner_token"]
            and self.document.get("expires_at") > query["expires_at"]["$gt"]
        ):
            self.document.update(update["$set"])
            return type("UpdateResult", (), {"matched_count": 1})()
        return type("UpdateResult", (), {"matched_count": 0})()

    async def delete_one(self, query):
        if (
            self.document is not None
            and self.document.get("_id") == query["_id"]
            and self.document.get("owner_token") == query["owner_token"]
        ):
            self.document = None
            return type("DeleteResult", (), {"deleted_count": 1})()
        return type("DeleteResult", (), {"deleted_count": 0})()


def make_db():
    db = Database.__new__(Database)
    db.file_ingest_locks_col = cast(Any, FakeClaimCollection())
    return db


async def test_ingest_claim_release_is_scoped_to_owner_token():
    db = make_db()

    first_token = await db.acquire_file_ingest_claim("unique-file", ttl_seconds=60)
    assert first_token

    # Simulate a long copy: the first lease expires and another worker takes it.
    db.file_ingest_locks_col.document["expires_at"] = (
        datetime.datetime.now(datetime.UTC) - datetime.timedelta(seconds=1)
    )
    second_token = await db.acquire_file_ingest_claim("unique-file", ttl_seconds=60)
    assert second_token
    assert second_token != first_token

    assert await db.release_file_ingest_claim("unique-file", first_token) is False
    assert db.file_ingest_locks_col.document["owner_token"] == second_token

    assert await db.release_file_ingest_claim("unique-file", second_token) is True
    assert db.file_ingest_locks_col.document is None


async def test_ingest_claim_returns_none_when_another_worker_owns_live_lease():
    db = make_db()

    token = await db.acquire_file_ingest_claim("unique-file", ttl_seconds=60)
    assert token
    assert await db.acquire_file_ingest_claim("unique-file", ttl_seconds=60) is None


async def test_ingest_claim_renewal_requires_current_owner():
    db = make_db()
    token = await db.acquire_file_ingest_claim("unique-file", ttl_seconds=60)
    assert token

    old_expiry = db.file_ingest_locks_col.document["expires_at"]
    assert await db.renew_file_ingest_claim(
        "unique-file", token, ttl_seconds=120
    ) is True
    assert db.file_ingest_locks_col.document["expires_at"] > old_expiry

    assert await db.renew_file_ingest_claim(
        "unique-file", "wrong-owner", ttl_seconds=120
    ) is False
