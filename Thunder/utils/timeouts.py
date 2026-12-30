"""Default client-side time budget for MongoDB operations."""

from contextlib import AbstractContextManager
from typing import Any

from pymongo import timeout

DB_OPERATION_TIMEOUT_SECONDS = 8.0
DB_SAMPLE_TIMEOUT_SECONDS = 1.0
DB_SAMPLE_WAIT_SECONDS = 2.0
DB_BULK_TIMEOUT_SECONDS = 30.0
DB_INDEX_TIMEOUT_SECONDS = 300.0


def db_timeout(seconds: float = DB_OPERATION_TIMEOUT_SECONDS) -> AbstractContextManager[Any]:
    """Bound one awaited database operation end to end."""
    return timeout(seconds)
