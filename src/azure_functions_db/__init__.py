from __future__ import annotations

from typing import TYPE_CHECKING

__version__ = "0.9.3"

from .adapter import SqlAlchemySource
from .binding import DbReader, DbWriter
from .core.config import DbConfig
from .core.engine import EngineProvider
from .core.errors import (
    ConfigurationError,
    CursorSerializationError,
    DbConnectionError,
    DbError,
    NotFoundError,
    QueryError,
    WriteError,
)
from .core.types import CursorPart, CursorValue
from .decorator import DbBindings, DbOut, get_db_metadata
from .observability import (
    MetricsCollector,
)
from .trigger.context import PollContext
from .trigger.errors import (
    CommitError,
    FetchError,
    HandlerError,
    LeaseAcquireError,
    LostLeaseError,
)
from .trigger.events import RowChange
from .trigger.poll import PollTrigger
from .trigger.retry import RetryPolicy

if TYPE_CHECKING:
    from .state import BlobCheckpointStore

__all__ = [
    "__version__",
    "BlobCheckpointStore",
    "CommitError",
    "ConfigurationError",
    "CursorPart",
    "CursorSerializationError",
    "CursorValue",
    "DbBindings",
    "DbConnectionError",
    "DbConfig",
    "DbError",
    "DbReader",
    "DbWriter",
    "EngineProvider",
    "FetchError",
    "HandlerError",
    "LeaseAcquireError",
    "LostLeaseError",
    "MetricsCollector",
    "NotFoundError",
    "DbOut",
    "get_db_metadata",
    "PollContext",
    "PollTrigger",
    "QueryError",
    "RetryPolicy",
    "RowChange",
    "SqlAlchemySource",
    "WriteError",
]


# Hidden from type checkers: a visible module ``__getattr__`` would make them accept
# any misspelled name imported from this module.
if not TYPE_CHECKING:

    def __getattr__(name: str) -> object:
        # Loaded on first use so SQL-only applications do not import the Blob SDK.
        if name == "BlobCheckpointStore":
            from .state.blob import BlobCheckpointStore

            globals()[name] = BlobCheckpointStore
            return BlobCheckpointStore
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def __dir__() -> list[str]:
    return sorted({*globals(), *__all__})
