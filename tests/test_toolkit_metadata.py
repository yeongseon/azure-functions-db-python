from __future__ import annotations

from collections.abc import Callable
import functools
import inspect
import itertools
import json
from pathlib import Path
from typing import Any

from pydantic import BaseModel
import pytest

from azure_functions_db import DbBindings, get_db_metadata
from azure_functions_db.trigger.events import RowChange
from tests.test_poll_trigger import FakeSourceAdapter, FakeStateStore

_FIXTURE = Path(__file__).parent / "fixtures" / "db_metadata_v1.json"


class MyModel(BaseModel):
    id: int
    name: str


def test_input_pk_sets_metadata() -> None:
    """Test that input decorator with PK sets toolkit metadata."""
    db = DbBindings()

    @db.input("user", url="sqlite:///test.db", table="users", pk={"id": 1})
    def handler(user: object) -> None:
        pass

    assert getattr(handler, "_azure_functions_metadata")["db"] == {
        "version": 1,
        "bindings": [
            {
                "kind": "input",
                "parameter": "user",
                "connection_setting": "sqlite:///test.db",
                "resource": {"table": "users"},
                "query_kind": "pk",
            }
        ],
        "injections": [],
    }


def test_input_query_sets_metadata() -> None:
    """Test that input decorator with query sets correct query_kind."""
    db = DbBindings()

    @db.input("rows", url="sqlite:///test.db", query="SELECT 1")
    def handler(rows: object) -> None:
        pass

    assert getattr(handler, "_azure_functions_metadata")["db"] == {
        "version": 1,
        "bindings": [
            {
                "kind": "input",
                "parameter": "rows",
                "connection_setting": "sqlite:///test.db",
                "resource": {},
                "query_kind": "text",
            }
        ],
        "injections": [],
    }


def test_input_with_model_sets_model_ref() -> None:
    """Test that input decorator with model sets model_ref in metadata."""
    db = DbBindings()

    @db.input(
        "item",
        url="sqlite:///test.db",
        table="t",
        pk={"id": 1},
        model=MyModel,
    )
    def handler(item: object) -> None:
        pass

    metadata = getattr(handler, "_azure_functions_metadata")
    db_meta = metadata["db"]
    binding = db_meta["bindings"][0]
    assert "model_ref" in binding
    assert "MyModel" in binding["model_ref"]


def test_output_sets_metadata() -> None:
    """Test that output decorator sets toolkit metadata correctly."""
    db = DbBindings()

    @db.output("out", url="sqlite:///test.db", table="orders")
    def handler(out: object) -> None:
        pass

    assert getattr(handler, "_azure_functions_metadata")["db"] == {
        "version": 1,
        "bindings": [
            {
                "kind": "output",
                "parameter": "out",
                "connection_setting": "sqlite:///test.db",
                "resource": {"table": "orders"},
            }
        ],
        "injections": [],
    }


def test_trigger_sets_metadata() -> None:
    """Test that trigger decorator sets toolkit metadata."""
    db = DbBindings()

    @db.trigger(
        arg_name="events",
        source=FakeSourceAdapter(batches=[]),
        checkpoint_store=FakeStateStore(),
    )
    def handler(events: list[RowChange]) -> None:
        pass

    assert getattr(handler, "_azure_functions_metadata")["db"] == {
        "version": 1,
        "bindings": [{"kind": "trigger", "parameter": "events"}],
        "injections": [],
    }


def test_inject_reader_sets_metadata() -> None:
    """Test that inject_reader decorator sets metadata with injections."""
    db = DbBindings()

    @db.inject_reader("reader", url="sqlite:///test.db")
    def handler(reader: object) -> None:
        pass

    assert getattr(handler, "_azure_functions_metadata")["db"] == {
        "version": 1,
        "bindings": [],
        "injections": [{"kind": "reader", "parameter": "reader"}],
    }


def test_inject_writer_sets_metadata() -> None:
    """Test that inject_writer decorator sets metadata with injections."""
    db = DbBindings()

    @db.inject_writer("writer", url="sqlite:///test.db", table="t")
    def handler(writer: object) -> None:
        pass

    assert getattr(handler, "_azure_functions_metadata")["db"] == {
        "version": 1,
        "bindings": [],
        "injections": [{"kind": "writer", "parameter": "writer"}],
    }


def test_stacked_decorators_merge_metadata() -> None:
    """Test that stacking input and output decorators merges bindings."""
    db = DbBindings()

    @db.input("user", url="sqlite:///test.db", table="users", pk={"id": 1})
    @db.output("out", url="sqlite:///test.db", table="orders")
    def handler(user: object, out: object) -> None:
        pass

    metadata = getattr(handler, "_azure_functions_metadata")
    db_meta = metadata["db"]
    assert len(db_meta["bindings"]) == 2
    kinds = {b["kind"] for b in db_meta["bindings"]}
    assert kinds == {"input", "output"}
    assert db_meta["injections"] == []


def test_stacked_preserves_other_namespaces() -> None:
    """Test that db decorator preserves other toolkit metadata namespaces."""
    db = DbBindings()

    def handler(out: object) -> None:
        pass

    # Manually set metadata for another namespace
    setattr(
        handler,
        "_azure_functions_metadata",
        {"validation": {"version": 1, "rules": []}},
    )

    # Apply db decorator
    handler = db.output("out", url="sqlite:///test.db", table="t")(handler)

    metadata = getattr(handler, "_azure_functions_metadata")
    assert "validation" in metadata
    assert "db" in metadata
    assert metadata["validation"] == {"version": 1, "rules": []}
    assert "bindings" in metadata["db"]


def test_decorator_order_independent() -> None:
    """Test that decorator order doesn't affect binding count."""
    db1 = DbBindings()
    db2 = DbBindings()

    # Order 1: output then input
    @db1.input("user", url="sqlite:///test.db", table="users", pk={"id": 1})
    @db1.output("out", url="sqlite:///test.db", table="orders")
    def handler1(user: object, out: object) -> None:
        pass

    # Order 2: input then output
    @db2.output("out", url="sqlite:///test.db", table="orders")
    @db2.input("user", url="sqlite:///test.db", table="users", pk={"id": 1})
    def handler2(user: object, out: object) -> None:
        pass

    meta1 = getattr(handler1, "_azure_functions_metadata")["db"]
    meta2 = getattr(handler2, "_azure_functions_metadata")["db"]

    assert len(meta1["bindings"]) == 2
    assert len(meta2["bindings"]) == 2

    # Both should have one input and one output (regardless of order)
    kinds1 = {b["kind"] for b in meta1["bindings"]}
    kinds2 = {b["kind"] for b in meta2["bindings"]}
    assert kinds1 == {"input", "output"}
    assert kinds2 == {"input", "output"}


def test_get_db_metadata_returns_none_for_undecorated() -> None:
    """Test that get_db_metadata returns None for undecorated function."""

    def undecorated() -> None:
        pass

    result = get_db_metadata(undecorated)
    assert result is None


def test_async_handler_sets_metadata() -> None:
    """Test that metadata is set correctly on async handlers."""
    db = DbBindings()

    @db.input("user", url="sqlite:///test.db", table="users", pk={"id": 1})
    async def handler(user: object) -> None:
        pass

    metadata = getattr(handler, "_azure_functions_metadata")
    assert metadata is not None
    db_meta = metadata["db"]
    assert db_meta["version"] == 1
    assert len(db_meta["bindings"]) == 1
    binding = db_meta["bindings"][0]
    assert binding["kind"] == "input"
    assert binding["parameter"] == "user"
    assert binding["connection_setting"] == "sqlite:///test.db"
    assert binding["resource"] == {"table": "users"}
    assert binding["query_kind"] == "pk"
    assert db_meta["injections"] == []


def _neighbor(namespace: str, version: int) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    """Stand in for a toolkit decorator that owns another metadata namespace."""

    def decorate(fn: Callable[..., Any]) -> Callable[..., Any]:
        if inspect.iscoroutinefunction(fn):

            @functools.wraps(fn)
            async def wrapper(*args: Any, **kwargs: Any) -> Any:
                return await fn(*args, **kwargs)

        else:

            @functools.wraps(fn)
            def wrapper(*args: Any, **kwargs: Any) -> Any:
                return fn(*args, **kwargs)

        # DbBindings reads the wrapper's own signature, not ``__wrapped__``.
        setattr(wrapper, "__signature__", inspect.signature(fn))
        existing = getattr(fn, "_azure_functions_metadata", {})
        setattr(
            wrapper,
            "_azure_functions_metadata",
            {**existing, namespace: {"version": version}},
        )
        return wrapper

    return decorate


@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize("order", list(itertools.permutations(["db", "validation", "logging"])))
def test_composed_decorators_match_producer_fixture(order: tuple[str, ...], is_async: bool) -> None:
    """``db`` metadata and parameter ownership survive every stacking order.

    The fixture is plain JSON so that a consumer package can copy it into its own
    tests without depending on this one. ``version`` 2 stands for a neighbor that
    has moved on.
    """
    decorators = {
        "db": DbBindings().output("out", url="%DB_URL%", table="orders"),
        "validation": _neighbor("validation", 2),
        "logging": _neighbor("logging", 1),
    }

    def sync_handler(req: object, out: object) -> None:
        pass

    async def async_handler(req: object, out: object) -> None:
        pass

    handler: Callable[..., Any] = async_handler if is_async else sync_handler
    for name in reversed(order):
        handler = decorators[name](handler)

    expected = json.loads(_FIXTURE.read_text(encoding="utf-8"))
    assert getattr(handler, "_azure_functions_metadata") == {
        **expected,
        "validation": {"version": 2},
        "logging": {"version": 1},
    }
    assert list(inspect.signature(handler).parameters) == ["req"]
    assert inspect.iscoroutinefunction(handler) is is_async
