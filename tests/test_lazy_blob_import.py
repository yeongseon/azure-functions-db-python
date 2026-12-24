"""SQL-only imports must not load the Blob SDK (#570)."""

from __future__ import annotations

import subprocess
import sys


def _run(code: str) -> None:
    subprocess.run([sys.executable, "-c", code], check=True)


def test_importing_the_package_does_not_load_the_blob_sdk() -> None:
    _run(
        "import sys, azure_functions_db, azure_functions_db.state\n"
        "assert not [m for m in sys.modules if m.startswith('azure.storage')]"
    )


def test_blob_checkpoint_store_is_available_from_both_public_paths() -> None:
    _run(
        "from azure_functions_db import BlobCheckpointStore as root\n"
        "from azure_functions_db.state import BlobCheckpointStore as state\n"
        "from azure_functions_db.state.blob import BlobCheckpointStore as defined\n"
        "assert root is state is defined"
    )


def test_state_blob_submodule_attribute_stays_reachable() -> None:
    _run(
        "import azure_functions_db\n"
        "assert azure_functions_db.state.blob.BlobCheckpointStore is not None"
    )
