"""Wall-clock budgets shared by bounded operations.

The MongoDB client carries a default client-side operation timeout as a safety
net. Per-operation contexts can extend that budget for work such as index
creation while keeping a single deadline for the complete operation.
"""

from contextlib import AbstractContextManager
from typing import Any

from pymongo import timeout

DB_OPERATION_TIMEOUT_SECONDS = 8.0
DB_SAMPLE_TIMEOUT_SECONDS = 1.0
DB_SAMPLE_WAIT_SECONDS = 2.0
DB_BULK_TIMEOUT_SECONDS = 30.0
DB_INDEX_TIMEOUT_SECONDS = 300.0


def db_timeout(seconds: float = DB_OPERATION_TIMEOUT_SECONDS) -> AbstractContextManager[Any]:
    """Bound one awaited database operation, including server selection and I/O."""
    return timeout(seconds)
