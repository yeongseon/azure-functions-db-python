from typing import TYPE_CHECKING

from azure_functions_db.state.errors import (
    FingerprintMismatchError,
    LeaseConflictError,
    StateStoreError,
)

if TYPE_CHECKING:
    from azure_functions_db.state.blob import BlobCheckpointStore

__all__ = [
    "BlobCheckpointStore",
    "FingerprintMismatchError",
    "LeaseConflictError",
    "StateStoreError",
]


def __getattr__(name: str) -> object:
    # Loaded on first use so SQL-only applications do not import the Blob SDK.
    if name == "BlobCheckpointStore":
        from azure_functions_db.state.blob import BlobCheckpointStore

        globals()[name] = BlobCheckpointStore
        return BlobCheckpointStore
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def __dir__() -> list[str]:
    return sorted({*globals(), *__all__})
