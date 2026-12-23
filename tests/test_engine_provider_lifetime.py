"""Regression tests for #572: EngineProvider instances must stay collectable."""

from __future__ import annotations

import gc
from pathlib import Path
from unittest.mock import patch
import weakref

from sqlalchemy import text

from azure_functions_db.core.config import DbConfig
from azure_functions_db.core.engine import EngineProvider


def test_dropped_provider_is_collected_and_disposes_its_engine(tmp_path: Path) -> None:
    config = DbConfig(connection_url=f"sqlite:///{tmp_path / 'a.db'}")
    kept = EngineProvider()
    kept_engine = kept.get_engine(config)
    dropped = EngineProvider()
    engine = dropped.get_engine(config)
    reference = weakref.ref(dropped)

    with patch.object(engine, "dispose", wraps=engine.dispose) as dispose:
        del dropped
        gc.collect()

        assert reference() is None
        dispose.assert_called_once_with()

    assert kept.get_engine(config) is kept_engine
    with kept_engine.connect() as connection:
        assert connection.execute(text("select 1")).scalar() == 1
