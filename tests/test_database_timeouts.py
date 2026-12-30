"""MongoDB client-side timeout defaults and URI overrides."""

from Thunder.utils import database


class FakeDatabase:
    def __getattr__(self, _name):
        return object()


class FakeMongoClient:
    instances = []

    def __init__(self, uri, *args, **kwargs):
        self.uri = uri
        self.kwargs = kwargs
        self.instances.append(self)

    def __getitem__(self, _name):
        return FakeDatabase()


def test_database_sets_default_client_side_timeout(monkeypatch):
    FakeMongoClient.instances.clear()
    monkeypatch.setattr(database, "AsyncMongoClient", FakeMongoClient)

    database.Database("mongodb://localhost:27017", "test")

    assert FakeMongoClient.instances[-1].kwargs["timeoutMS"] == 8000


def test_database_respects_explicit_uri_timeout(monkeypatch):
    FakeMongoClient.instances.clear()
    monkeypatch.setattr(database, "AsyncMongoClient", FakeMongoClient)

    database.Database("mongodb://localhost:27017/?timeoutMS=1250", "test")

    assert "timeoutMS" not in FakeMongoClient.instances[-1].kwargs

def test_database_respects_blank_uri_timeout_option(monkeypatch):
    FakeMongoClient.instances.clear()
    monkeypatch.setattr(database, "AsyncMongoClient", FakeMongoClient)

    database.Database("mongodb://localhost:27017/?timeoutMS=", "test")

    assert "timeoutMS" not in FakeMongoClient.instances[-1].kwargs
