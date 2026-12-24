from importlib import import_module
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


# Hidden from type checkers: a visible module ``__getattr__`` would make them accept
# any misspelled name imported from this module.
if not TYPE_CHECKING:

    def __getattr__(name: str) -> object:
        # Loaded on first use so SQL-only applications do not import the Blob SDK.
        if name == "BlobCheckpointStore":
            from azure_functions_db.state.blob import BlobCheckpointStore

            globals()[name] = BlobCheckpointStore
            return BlobCheckpointStore
        # ``state.blob`` was bound by the eager import; keep attribute access working.
        if name == "blob":
            return import_module(f"{__name__}.blob")
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def __dir__() -> list[str]:
    return sorted({*globals(), *__all__})
