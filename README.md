# Azure Functions DB

> ⚠️ **Experimental** — pattern exploration. APIs and behavior may change. Not recommended as a production dependency yet.

> Part of the **Azure Functions Python DX Toolkit** — dogfood-tested by [azure-functions-cookbook-python](https://github.com/yeongseon/azure-functions-cookbook-python).

[![PyPI](https://img.shields.io/pypi/v/azure-functions-db.svg)](https://pypi.org/project/azure-functions-db/)
[![Downloads](https://static.pepy.tech/badge/azure-functions-db/month)](https://pepy.tech/project/azure-functions-db)
[![Python Version](https://img.shields.io/badge/python-3.11%20%7C%203.12%20%7C%203.13%20%7C%203.14-blue)](https://pypi.org/project/azure-functions-db/)
[![CI](https://github.com/yeongseon/azure-functions-db-python/actions/workflows/ci-test.yml/badge.svg)](https://github.com/yeongseon/azure-functions-db-python/actions/workflows/ci-test.yml)
[![Release](https://github.com/yeongseon/azure-functions-db-python/actions/workflows/publish.yml/badge.svg)](https://github.com/yeongseon/azure-functions-db-python/actions/workflows/publish.yml)
[![Security Scans](https://github.com/yeongseon/azure-functions-db-python/actions/workflows/security.yml/badge.svg)](https://github.com/yeongseon/azure-functions-db-python/actions/workflows/security.yml)
[![codecov](https://codecov.io/gh/yeongseon/azure-functions-db-python/branch/main/graph/badge.svg)](https://codecov.io/gh/yeongseon/azure-functions-db-python)
[![pre-commit](https://img.shields.io/badge/pre--commit-enabled-brightgreen?logo=pre-commit)](https://pre-commit.com/)
[![Docs](https://img.shields.io/badge/docs-yeongseon.dev-blue)](https://yeongseon.dev/azure-functions-python/db/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://github.com/yeongseon/azure-functions-db-python/blob/main/LICENSE)

Read this in: [한국어](https://github.com/yeongseon/azure-functions-db-python/blob/main/README.ko.md) | [日本語](https://github.com/yeongseon/azure-functions-db-python/blob/main/README.ja.md) | [简体中文](https://github.com/yeongseon/azure-functions-db-python/blob/main/README.zh-CN.md)

SQLAlchemy-based database integration for **Azure Functions Python v2** — binding-style
decorators for input/output/client injection and a polling-based pseudo trigger.
A SQLAlchemy dialect is a connection path, **not verified database support**;
see the [verification matrix](https://github.com/yeongseon/azure-functions-db-python/blob/main/docs/30-database-operation-support.md).

> **Not a native Azure Functions binding extension.**
> This package does **not** register native Azure Functions bindings with the Functions host. The `@db.input` / `@db.output` / `@db.trigger` decorators are Python function wrappers that resolve data, inject writers, or poll for changes around your handler. For runtime-native Azure SQL bindings, use the official extension (see below).

---

Part of the **Azure Functions Python DX Toolkit**
→ Bring FastAPI-like developer experience to Azure Functions

## Why this exists

Microsoft already ships [official Azure SQL bindings](https://learn.microsoft.com/azure/azure-functions/functions-bindings-azure-sql) — including a [SQL trigger](https://learn.microsoft.com/azure/azure-functions/functions-bindings-azure-sql-trigger) backed by SQL Change Tracking — for **Azure SQL Database** and **SQL Server**. If those cover your scenario, prefer them.

This package fills a different gap. Python teams on Azure Functions still have to hand-roll integration when they need:

- **No generic SQLAlchemy trigger** — the official SQL bindings target Azure SQL / SQL Server only.
- **No unified multi-dialect binding layer** — PostgreSQL, MySQL, SQLite, Oracle, DuckDB, CockroachDB, and other SQLAlchemy dialects each require custom code.
- **No SQLAlchemy-native reader/writer injection pattern** for the Python v2 programming model.
- **No first-class polling primitive** — checkpoint, lease, batching, idempotency, and at-least-once delivery built on top of the existing timer trigger.

> See [ADR-006 — Python Wrapper over Native Azure Functions Extension](https://github.com/yeongseon/azure-functions-db-python/blob/main/docs/27-ADR-006-no-native-extension.md) for the long-form rationale: why this project ships as a Python decorator wrapper on top of the timer trigger instead of a native .NET Azure Functions extension, what native binding metadata and scale-controller integration are traded away, and how the choice interacts with [ADR-001](https://github.com/yeongseon/azure-functions-db-python/blob/main/docs/16-ADR-001-pseudo-trigger-over-native.md), [ADR-002](https://github.com/yeongseon/azure-functions-db-python/blob/main/docs/17-ADR-002-sqlalchemy-centric-adapter.md), and [ADR-004](https://github.com/yeongseon/azure-functions-db-python/blob/main/docs/19-ADR-004-at-least-once-default.md).

## When to use this

Use **`azure-functions-db`** when:

- You need PostgreSQL, MySQL, SQLite, Oracle, DuckDB, CockroachDB, or another SQLAlchemy dialect.
- You want Python decorator-based input / output / client injection that maps cleanly onto v2 handlers.
- You want timer-driven polling with checkpoint and lease control instead of a host-managed trigger extension.
- You want local-first, testable DB integration without depending on a native Functions extension.

Use the **official Azure SQL bindings** when:

- You target Azure SQL Database or SQL Server.
- You want a runtime-native SQL trigger / input binding / output binding registered with the Functions host.
- You rely on SQL Change Tracking and extension-managed scaling for your trigger source.

## What it does

- **Poll-based pseudo trigger** — change detection via cursor-column polling, with checkpoint, lease, batching, and at-least-once delivery on top of an Azure Functions timer trigger.
- **SQLAlchemy dialect access** — SQLite and driver extras for PostgreSQL, MySQL
  and SQL Server; third-party dialects need their own driver and verification.
- **Single `pip install`** — one package with optional extras for the common database drivers.
- **Input-style data injection** — `@db.input` resolves query results and passes them to your handler.
- **Output-style writer injection** — `@db.output` injects a `DbOut` writer; you call `.set(...)` to write explicitly.
- **Client injection** — `@db.inject_reader` / `@db.inject_writer` provide imperative `DbReader` / `DbWriter` clients for multi-statement reads or transactional writes.

## Compared with official Azure SQL bindings

**Quick pick:**

- Azure SQL / SQL Server only, and you want the Functions host to manage everything → prefer the [official Azure SQL bindings](https://learn.microsoft.com/azure/azure-functions/functions-bindings-azure-sql).
- PostgreSQL, MySQL or SQLite exploration with Python wrappers → consider this
  experimental package after checking the database/feature evidence.
- Custom polling source → experimental [`SourceAdapter`](https://github.com/yeongseon/azure-functions-db-python/blob/main/docs/05-adapter-sdk.md) extension point; no MongoDB, Kafka or HTTP adapters are shipped or certified.
- Native binding metadata visible to Portal / scale controllers → the official extension. This package deliberately does not register with the host — see [ADR-006](https://github.com/yeongseon/azure-functions-db-python/blob/main/docs/27-ADR-006-no-native-extension.md).

| Axis                              | Official Azure SQL bindings                       | `azure-functions-db-python`                                    |
| --------------------------------- | ------------------------------------------------- | -------------------------------------------------------------- |
| Databases                         | Azure SQL Database, SQL Server                    | PostgreSQL, MySQL, SQL Server + any SQLAlchemy dialect (BYOD)  |
| Trigger mechanism                 | Polling over SQL Change Tracking                  | Cursor-column polling on the timer trigger                     |
| External side effects             | Retried batches require application idempotency   | At-least-once — handlers must be idempotent                    |
| Checkpoint storage                | Leases in the source DB (`az_func` schema)        | Azure Blob Storage via `BlobCheckpointStore`                   |
| Extension language / distribution | C# / .NET, extension bundle                       | Python, `pip install`                                          |
| Native binding metadata           | Yes                                               | No — only the underlying timer trigger is visible to the host |

> **Full comparison** — see [`azure-functions-db` vs Official Azure SQL Bindings](https://github.com/yeongseon/azure-functions-db-python/blob/main/docs/28-vs-official-azure-sql-bindings.md) for the axis-by-axis breakdown (supported databases, trigger mechanism, scaling integration, delivery guarantee, checkpoint storage and lifecycle, local testing experience, SQLAlchemy compatibility / BYOD, and production readiness).

## Choose your integration path

| Path | When to use | What to do |
|------|-------------|------------|
| **Built-in extras** | PostgreSQL, MySQL, or SQL Server | `pip install azure-functions-db[postgres]` and go |
| **Bring your own SQLAlchemy database** | Oracle, CockroachDB, DuckDB, or any other RDBMS with a SQLAlchemy dialect | Install the driver, use the SQLAlchemy connection URL |
| **Experimental custom source** *(triggers only)* | You own source ordering and delivery verification | See the actual [`SourceAdapter` protocol](https://github.com/yeongseon/azure-functions-db-python/blob/main/docs/05-adapter-sdk.md); no non-SQL adapters are shipped |

<details>
<summary><strong>Bring your own database &amp; custom trigger sources</strong></summary>

### Bring your own database

The bindings and `SqlAlchemySource` are designed to work with **any database that has a SQLAlchemy dialect**. The built-in extras just bundle common drivers for convenience.

Three steps:

1. **Install the driver** — e.g. `pip install oracledb` for Oracle
2. **Use the SQLAlchemy URL** — e.g. `url="oracle+oracledb://user:pass@host/db"`
3. **Pass engine options if needed** — create one `DbConfig` and pass that exact
   config as `db_config=...` alongside a shared `EngineProvider`

```python
from azure_functions_db import DbBindings, DbConfig, EngineProvider

db = DbBindings()
config = DbConfig(
    connection_url="oracle+oracledb://user:pass@host:1521/mydb",
    engine_kwargs={"pool_pre_ping": True},
    connect_args={"timeout": 30},
)
provider = EngineProvider()

@db.input("rows", db_config=config, engine_provider=provider,
          query="SELECT * FROM orders WHERE status = :status",
          params={"status": "pending"})
def read_oracle_orders(rows: list[dict]) -> None:
    for row in rows:
        print(row)
```

The same applies to triggers — `SqlAlchemySource` accepts any SQLAlchemy URL:

```python
from azure_functions_db import SqlAlchemySource

source = SqlAlchemySource(
    url="oracle+oracledb://user:pass@host:1521/mydb",
    table="orders",
    cursor_column="updated_at",
    pk_columns=["id"],
)
```

> **Note:** SQLite has real tests too. Extras bundle drivers, not certification
> for every feature or Azure environment. Other dialects remain unverified here;
> see the [database evidence](https://github.com/yeongseon/azure-functions-db-python/blob/main/docs/30-database-operation-support.md).

> See [`examples/byod_oracle/`](https://github.com/yeongseon/azure-functions-db-python/tree/main/examples/byod_oracle/) for a complete runnable Function App and [`examples/usage_byod.py`](https://github.com/yeongseon/azure-functions-db-python/blob/main/examples/usage_byod.py) for a minimal standalone script.

### Custom trigger source

The experimental [`SourceAdapter`](https://github.com/yeongseon/azure-functions-db-python/blob/main/docs/05-adapter-sdk.md) protocol allows custom polling sources for triggers only. It is not certified support for MongoDB, Kafka or REST ingestion; no such adapters are shipped. You must verify source ordering, normalization and checkpoint semantics. Prefer the built-in SQLAlchemy path for database integration.

</details>



## Installation

For the no-cloud SQLite first run:

```bash
python -m pip install "azure-functions-db==0.9.2"
```

Verified on 2026-12-24: PyPI offered **0.9.2**, matching GitHub release
**v0.9.2**. Source/main APIs are not necessarily the installed wheel's API.
Current project target: Python 3.11–3.14. Driver extras below install dependencies,
not certification; consult the [evidence matrix](https://github.com/yeongseon/azure-functions-db-python/blob/main/docs/30-database-operation-support.md).

```bash
# Core package (pick your database)
pip install azure-functions-db[postgres]
pip install azure-functions-db[mysql]
pip install azure-functions-db[mssql]

# Multiple databases
pip install azure-functions-db[postgres,mysql]

# All drivers
pip install azure-functions-db[all]
```

Your Function App dependencies should include:

```text
azure-functions
azure-functions-db[postgres]
```

## Quick Start

Save this complete script as `quickstart.py` in a disposable directory. It
recreates `users` in local `quickstart.db`: no server, Azure account, Docker,
Azurite or Functions host required. Install the published package above first.

```python
import sqlite3
from importlib.metadata import version

from azure_functions_db import DbBindings, DbOut, EngineProvider

with sqlite3.connect("quickstart.db") as connection:
    connection.execute("DROP TABLE IF EXISTS users")
    connection.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL)")

db = DbBindings()
provider = EngineProvider()
url = "sqlite:///quickstart.db"


@db.output("out", url=url, table="users", engine_provider=provider)
def create_user(out: DbOut) -> str:
    out.set({"id": 1, "name": "Ada"})
    return "Created"


@db.input("users", url=url,
          query="SELECT id, name FROM users WHERE id >= :minimum ORDER BY id",
          params={"minimum": 1}, engine_provider=provider)
def list_users(users: list[dict]) -> list[dict]:
    return users


try:
    print("azure-functions-db", version("azure-functions-db"))
    print(create_user())
    print(list_users())
finally:
    provider.dispose_all()
```

Run `python quickstart.py`. Captured stdout from published PyPI 0.9.2 on
Python 3.11.18 with SQLAlchemy 2.1.10 (no warnings):

```text
azure-functions-db 0.9.2
Created
[{'id': 1, 'name': 'Ada'}]
```

This verifies Python wrappers, not an Azure Functions deployment. `DbOut.set()`
writes immediately; a handler's return does not write implicitly. Continue with
the [host composition guide](https://github.com/yeongseon/azure-functions-db-python/blob/main/docs/getting-started.md#decorator-order),
[connection budget](https://github.com/yeongseon/azure-functions-db-python/blob/main/docs/25-engine-provider-pooling.md#connection-lifecycle) and
[passwordless Azure SQL example](https://github.com/yeongseon/azure-functions-db-python/blob/main/docs/examples/managed_identity_mssql.md).

<details>
<summary><strong>Decorator reference and advanced examples</strong></summary>

These existing fragments require their named tables/settings and may describe
main-only APIs. For task-oriented reading, use the documentation site.

### Which decorator to use?

| Need | Decorator | Mode |
|------|-----------|------|
| Read data into handler | `input` | Input-style data injection |
| Write data to DB | `output` | Output-style writer injection |
| Complex reads (multiple queries) | `inject_reader` | Imperative client injection |
| Complex writes (transactions) | `inject_writer` | Imperative client injection |
| React to DB changes | `trigger` | Poll-based pseudo trigger |

> All decorators are Python function wrappers. They are **not** registered as native Azure Functions bindings with the host.

<details>
<summary><strong>Plumbing: attaching to an Azure Functions handler</strong></summary>

The decorator snippets below show only the binding decorator. In a real Function App you stack them on top of a native Azure Functions trigger (`@app.route`, `@app.schedule`, …):

> Decorator **order** matters here because of how the Azure Functions Python worker binds handler parameters by name. See [How the worker binds handlers](https://yeongseon.dev/azure-functions-python/platform/how-the-worker-binds-handlers/) for the underlying mechanics.

```python
import azure.functions as func
from azure_functions_db import DbBindings, DbOut

app = func.FunctionApp()
db = DbBindings()

@app.function_name(name="create_order")
@app.route(route="orders", auth_level=func.AuthLevel.FUNCTION)
@db.output("out", url="%DB_URL%", table="orders")
def create_order(req: func.HttpRequest, out: DbOut) -> func.HttpResponse:
    out.set({"id": 1, "status": "pending"})
    return func.HttpResponse("Created", status_code=201)
```

</details>

### Input-style data injection

`@db.input` injects the actual query result into your handler — no client needed.

**Row lookup mode** — fetch a single row by primary key:

```python
from azure_functions_db import DbBindings

db = DbBindings()

# Static primary key
@db.input("user", url="%DB_URL%", table="users", pk={"id": 42})
def load_user(user: dict | None) -> None:
    if user:
        print(user["name"])

# Dynamic primary key — resolved from handler kwargs
@db.input("user", url="%DB_URL%", table="users",
             pk=lambda req: {"id": req.params["id"]})
def get_user(req, user: dict | None) -> None:
    print(user)
```

**Query mode** — fetch multiple rows with SQL:

```python
# Multiple rows by SQL query
@db.input("users", url="%DB_URL%",
             query="SELECT * FROM users WHERE active = :active",
             params={"active": True})
def list_active_users(users: list[dict]) -> None:
    for user in users:
        print(user["email"])
```

### Output-style writer injection

`@db.output` injects a `DbOut` instance into your handler — call `.set()` to write explicitly.

```python
from azure_functions_db import DbBindings, DbOut

db = DbBindings()

# Insert — call .set() with a dict for single row, list[dict] for batch
@db.output("out", url="%DB_URL%", table="orders")
def create_order(out: DbOut) -> str:
    out.set({"id": 1, "status": "pending", "total": 99.99})
    return "Created"

# Upsert — set action and conflict_columns
@db.output("out", url="%DB_URL%", table="orders",
              action="upsert", conflict_columns=["id"])
def upsert_orders(out: DbOut) -> str:
    out.set([
        {"id": 1, "status": "shipped", "total": 99.99},
        {"id": 2, "status": "pending", "total": 49.99},
    ])
    return "Upserted"
```

The handler's return value is independent of the write — use it for HTTP responses or anything else:

```python
import azure.functions as func
from azure_functions_db import DbBindings, DbOut

db = DbBindings()

@db.output("out", url="%DB_URL%", table="orders")
def create_order(req: func.HttpRequest, out: DbOut) -> func.HttpResponse:
    out.set({"id": 1, "status": "pending"})
    return func.HttpResponse("Created", status_code=201)
```

Supported upsert dialects: PostgreSQL, SQLite, MySQL.

`DbOut.set([])` is an explicit no-op: it accepts an empty list (e.g. when your handler computed nothing to write) and emits no SQL. Calling `set` again with a non-empty payload after a no-op still writes normally.

### Client injection (imperative escape hatches)

For complex operations (multiple queries, transactions, update/delete), use `inject_reader` / `inject_writer` to receive a client instance:

```python
from azure_functions_db import DbBindings, DbReader, DbWriter

db = DbBindings()

@db.inject_reader("reader", url="%DB_URL%", table="users")
def complex_read(reader: DbReader) -> None:
    user = reader.get(pk={"id": 42})
    orders = reader.query("SELECT * FROM orders WHERE user_id = :uid", params={"uid": 42})

    total = reader.scalar("SELECT COUNT(*) FROM users")
    profile = reader.one("SELECT * FROM users WHERE id = :id", params={"id": 42})
    maybe_admin = reader.one_or_none(
        "SELECT * FROM admins WHERE user_id = :uid", params={"uid": 42}
    )

@db.inject_writer("writer", url="%DB_URL%", table="orders")
def complex_write(writer: DbWriter) -> None:
    writer.insert(data={"id": 1, "status": "pending"})
    writer.update(data={"status": "shipped"}, pk={"id": 1})
    writer.delete(pk={"id": 1})
```

#### Atomic multi-statement writes — `DbWriter.transaction()`

`transaction()` is a context manager that opens a single SQLAlchemy connection, begins a transaction, and shares it across every `insert` / `upsert` / `update` / `delete` call made on the same writer inside the `with` block. The transaction commits on successful exit and rolls back on any exception, including `WriteError` raised by individual write calls.

```python
@db.inject_writer("writer", url="%DB_URL%", table="orders")
def transfer(writer: DbWriter) -> None:
    with writer.transaction():
        writer.insert(data={"id": 1, "status": "pending", "total": 99.99})
        writer.update(data={"status": "shipped"}, pk={"id": 1})
```

Notes:

- Nested transactions are not supported; calling `transaction()` while one is active raises `WriteError`.
- After the `with` block exits the writer returns to its default per-call autocommit behavior.
- `transaction()` works only on the imperative `DbWriter` (`inject_writer`). The `@db.output` `DbOut` writer commits its single `.set(...)` call atomically and does not need a transaction wrapper.

#### `DbReader` row-shape helpers

| Method | Rows | Behavior |
|---|---|---|
| `reader.scalar(sql, params=...)` | 0 or 1 | First column of the row, or `None` for zero rows. Multiple rows raise `QueryError`. |
| `reader.one(sql, params=...)` | exactly 1 | Returns a `dict[str, object]`. Zero or multiple rows raise `QueryError`. |
| `reader.one_or_none(sql, params=...)` | 0 or 1 | Returns a `dict[str, object]` or `None`. Multiple rows raise `QueryError`. |

### Trigger (poll-based pseudo trigger)

**Before configuring polling:** an increasing timestamp/sequence is not enough
for no-miss delivery. Late commits below a saved cursor can be permanently
missed. Require documented commit-visibility ordering, or use CDC/a durable
outbox consumption design. See [late commits and safe cursors](https://github.com/yeongseon/azure-functions-db-python/blob/main/docs/34-late-commits-and-cursors.md)
before selecting `cursor_column`.

> **This is a pseudo trigger, not a native Azure Functions trigger.**
> `@db.trigger` does not register a binding with the Functions host. It must be stacked **on top of a real Azure Functions trigger** (typically `@app.schedule` / timer) that fires the polling loop.
>
> Delivery is **at-least-once**. Duplicates may occur during process crashes, lease transitions, or checkpoint commit failures. **Handlers must be idempotent.** See [Polling Runtime & Failure Scenarios](https://github.com/yeongseon/azure-functions-db-python/blob/main/docs/24-polling-runtime-semantics.md) for the full operational reference (tick lifecycle, duplicate windows, lease tuning, recovery procedures), [Production Checklist](https://github.com/yeongseon/azure-functions-db-python/blob/main/docs/26-polling-production-checklist.md) before going to production, and [Semantics — Duplicate Windows](https://github.com/yeongseon/azure-functions-db-python/blob/main/docs/03-semantics.md#13-duplicate-and-reprocessing-windows) for the formal contract.

#### Poll-trigger lifecycle

Set `AzureWebJobsStorage` in the process environment before importing these
examples and provision the `db-state` container. The Azure SDK does not expand
`%SETTING%` tokens: `os.environ["AzureWebJobsStorage"]` reads the actual value
and raises `KeyError: 'AzureWebJobsStorage'` immediately if it is missing.

One `PollRunner.tick()` runs per timer fire, using the concrete default components (`BlobCheckpointStore` + `SqlAlchemySource`). The step-by-step sequence diagram — plus the `StateStore` / `SourceAdapter` protocol names — lives in [Architecture — Trigger Flow](https://github.com/yeongseon/azure-functions-db-python/blob/main/docs/02-architecture.md#trigger-flow-poll-based-change-detection).

```python
import os

import azure.functions as func
from azure.storage.blob import ContainerClient
from azure_functions_db import BlobCheckpointStore, DbBindings, RowChange, SqlAlchemySource

app = func.FunctionApp()
db = DbBindings()

source = SqlAlchemySource(
    url="%ORDERS_DB_URL%",
    table="orders",
    schema="public",
    cursor_column="updated_at",
    pk_columns=["id"],
)

checkpoint_store = BlobCheckpointStore(
    container_client=ContainerClient.from_connection_string(
        conn_str=os.environ["AzureWebJobsStorage"],
        container_name="db-state",
    ),
    source_fingerprint=source.source_descriptor.fingerprint,
)

@app.function_name(name="orders_poll")
@app.schedule(schedule="0 */1 * * * *", arg_name="timer", use_monitor=True)
@db.trigger(arg_name="events", source=source, checkpoint_store=checkpoint_store)
def orders_poll(timer: func.TimerRequest, events: list[RowChange]) -> None:
    for event in events:
        # Idempotent processing required: the same `event` may be delivered more than once.
        print(f"Order {event.pk}: {event.op}")
```

> See [Python API Spec](https://github.com/yeongseon/azure-functions-db-python/blob/main/docs/04-python-api-spec.md) for the full API reference.

## Advanced

### Combined: Trigger + writer injection

Process database changes and write results to another table. Uses `EngineProvider` for shared connection pooling.

```python
import os

import azure.functions as func
from azure.storage.blob import ContainerClient

from azure_functions_db import (
    BlobCheckpointStore,
    DbBindings,
    DbOut,
    EngineProvider,
    RowChange,
    SqlAlchemySource,
)

app = func.FunctionApp()
db = DbBindings()

engine_provider = EngineProvider()

source = SqlAlchemySource(
    url="%SOURCE_DB_URL%",
    table="orders",
    cursor_column="updated_at",
    pk_columns=["id"],
    engine_provider=engine_provider,
)

checkpoint_store = BlobCheckpointStore(
    container_client=ContainerClient.from_connection_string(
        conn_str=os.environ["AzureWebJobsStorage"],
        container_name="db-state",
    ),
    source_fingerprint=source.source_descriptor.fingerprint,
)

@app.function_name(name="orders_poll")
@app.schedule(schedule="0 */1 * * * *", arg_name="timer", use_monitor=True)
@db.trigger(arg_name="events", source=source, checkpoint_store=checkpoint_store)
@db.output(
    "out",
    url="%DEST_DB_URL%",
    table="processed_orders",
    action="upsert",
    conflict_columns=["order_id"],
    engine_provider=engine_provider,
)
def orders_poll(timer: func.TimerRequest, events: list[RowChange], out: DbOut) -> None:
    out.set([
        {
            "order_id": event.pk["id"],
            "customer": event.after["name"],
            "processed_at": str(event.cursor),
        }
        for event in events
        if event.after is not None
    ])
```

See [`examples/trigger_with_binding/`](https://github.com/yeongseon/azure-functions-db-python/tree/main/examples/trigger_with_binding/) for a complete runnable sample, or [`examples/postgresql-poll-trigger/`](https://github.com/yeongseon/azure-functions-db-python/tree/main/examples/postgresql-poll-trigger/) for an end-to-end PostgreSQL + Azurite docker-compose setup.

## Built-in Extras

These databases have pre-packaged driver dependencies. Install the matching extra and you're ready to go.

| Database | Extra | Driver |
|----------|-------|--------|
| PostgreSQL | `azure-functions-db[postgres]` | [psycopg](https://www.psycopg.org/) |
| MySQL | `azure-functions-db[mysql]` | [PyMySQL](https://pymysql.readthedocs.io/) |
| SQL Server | `azure-functions-db[mssql]` | [pyodbc](https://github.com/mkleehammer/pyodbc) |

Other [SQLAlchemy dialects](https://docs.sqlalchemy.org/en/20/dialects/) may be
connectable with their driver installed; verify the operations you need rather
than assuming compatibility. See [Choose your integration path](#choose-your-integration-path).

### Support tiers

Verification is **per database, feature and environment**, not a two-tier promise:

| Tier | Databases | What it means |
|------|-----------|---------------|
| **Local verified** | SQLite | Real SQLite tests and published-wheel first run; not Azure shared-storage verification. |
| **CI lanes** | SQLite, PostgreSQL, MySQL, SQL Server | Selected service-backed tests; lane configuration alone is not a passing run. |
| **Azure lane** | PostgreSQL | HTTP input/output and client injection smoke; not polling or all database features. |
| **Dialect-connectable / unverified** | Oracle, CockroachDB, DuckDB and other third-party dialects | Bring your own driver and verify the features you use. |

SQL Server upsert is explicitly unsupported. See the
[database and feature evidence](https://github.com/yeongseon/azure-functions-db-python/blob/main/docs/30-database-operation-support.md) before
choosing a backend. The project remains experimental at every verification level.

## Scope

- Azure Functions Python **v2 programming model**
- Timer-triggered functions for poll-based change detection
- SQLAlchemy 2.0+ for database abstraction
- Checkpoint storage via Azure Blob Storage
- Read/write bindings via HTTP/Queue/Event triggers

This package does **not** implement a native Azure Functions trigger extension. It uses a poll-based approach on top of the existing timer trigger.

## Async handlers

For bounded fan-out, executor queues and per-worker connection budgets, see
[async execution and executor capacity](https://github.com/yeongseon/azure-functions-db-python/blob/main/docs/25-engine-provider-pooling.md#async-execution-and-executor-capacity).

`async def` handlers are supported for input, output and client injection.
Their reads and writes use synchronous SQLAlchemy operations offloaded through
`asyncio.to_thread`; async output/client methods must be awaited (for example
`await out.set(...)`). Direct synchronous clients do not offload themselves.
Polling is synchronous and is not part of this async path.

This package does **not** use SQLAlchemy `AsyncEngine` internally. If you need fully native asyncio drivers (e.g. `asyncpg`, `aiomysql`), drive them yourself outside the binding — `azure-functions-db` deliberately exposes a single sync engine path so behavior across dialects stays identical.

> **Exception — `@db.trigger` does not support async handlers.** Because `PollTrigger.run()` is synchronous, the `trigger` decorator rejects an async handler at decoration time by raising `ConfigurationError`; `PollTrigger.run()` additionally raises `TypeError` as a defensive runtime guard if it is ever handed an async callable. Use a synchronous handler for `@db.trigger`.

### Async writer transactions

The async writer proxy injected by `@db.inject_writer` into `async def` handlers exposes `insert`, `insert_many`, `upsert`, `upsert_many`, `update`, `delete`, `close`, and a `transaction()` async context manager for multi-statement atomicity.

Because SQLAlchemy `Connection` / `Transaction` objects are not safe to share across threads — and `asyncio.to_thread` does not pin work to a single OS thread — `transaction()` pins the **entire** transaction to one dedicated worker thread for the duration of the `async with` block. Every write issued through the yielded proxy is routed to that thread, so the underlying connection is only ever touched by a single thread. The transaction commits on normal exit and rolls back if the block raises:

```python
from azure_functions_db import DbBindings

db = DbBindings()


@db.inject_writer("writer", url="%DB_URL%", table="orders")
async def transfer(writer) -> None:
    async with writer.transaction() as tx:
        await tx.insert(data={"id": 1, "status": "pending"})
        await tx.update(data={"status": "shipped"}, pk={"id": 1})
```

Notes:

- Concurrent writes inside the block (e.g. via `asyncio.gather`) are **serialized** onto the pinned thread; a SQLAlchemy connection cannot be used concurrently even on one thread.
- A commit failure surfaces as `WriteError`; a failure during rollback is logged and the original exception is preserved.
- If you prefer to keep everything on a synchronous `DbWriter`, you can still wrap the whole unit in a single `asyncio.to_thread` call that drives `DbWriter.transaction()` end-to-end.

## Engine configuration

Binding decorators and `SqlAlchemySource` accept either `url=` for the default
configuration or `db_config=` for complete engine settings. The arguments are
mutually exclusive. Pass the same `DbConfig` and `EngineProvider` to bindings
that should share an engine; equivalent configurations share a cache entry,
while different pool, credential, or connection settings remain isolated.

Environment placeholders in `DbConfig.connection_url` are resolved before the
provider lookup. Bindings borrow provider-managed engines and never dispose
them; instances without a provider own and dispose their engine.

> **Note:** In `DbConfig`, pass driver-level `connect_args` via the dedicated `connect_args` field, **not** nested inside `engine_kwargs`. Nesting `connect_args` inside `engine_kwargs` raises `ConfigurationError` because `EngineProvider` already owns that argument and silently overriding it would mask user intent.

> See [EngineProvider Lifecycle & SQLAlchemy Pooling Guidance](https://github.com/yeongseon/azure-functions-db-python/blob/main/docs/25-engine-provider-pooling.md) for engine cache-key rules, recommended pool settings on Azure Functions (`pool_pre_ping`, `pool_recycle`, `pool_size` / `max_overflow`), per-dialect snippets, and SQLite test caveats.

## Observability

`azure-functions-db-python` exposes structured log helpers plus a lightweight `MetricsCollector` protocol so you can connect your own metrics backend without adding hard dependencies.

```python
from collections.abc import Mapping

from azure_functions_db import MetricsCollector, PollTrigger


class PrintMetricsCollector:
    def increment(
        self, name: str, value: float = 1, *, labels: Mapping[str, str] | None = None
    ) -> None:
        print("increment", name, value, labels)

    def observe(
        self, name: str, value: float, *, labels: Mapping[str, str] | None = None
    ) -> None:
        print("observe", name, value, labels)

    def set_gauge(
        self, name: str, value: float, *, labels: Mapping[str, str] | None = None
    ) -> None:
        print("gauge", name, value, labels)


trigger = PollTrigger(
    name="orders",
    source=source,
    checkpoint_store=checkpoint_store,
    metrics=PrintMetricsCollector(),
)
```

## Key Design Decisions

- **Pseudo trigger** — timer-based polling instead of native C# extension ([ADR-001](https://github.com/yeongseon/azure-functions-db-python/blob/main/docs/16-ADR-001-pseudo-trigger-over-native.md))
- **SQLAlchemy-centric** — single ORM layer for all databases ([ADR-002](https://github.com/yeongseon/azure-functions-db-python/blob/main/docs/17-ADR-002-sqlalchemy-centric-adapter.md))
- **Blob checkpoint** — Azure Blob Storage for checkpoint persistence ([ADR-003](https://github.com/yeongseon/azure-functions-db-python/blob/main/docs/18-ADR-003-blob-checkpoint-mvp.md))
- **At-least-once** — default delivery guarantee with idempotency support ([ADR-004](https://github.com/yeongseon/azure-functions-db-python/blob/main/docs/19-ADR-004-at-least-once-default.md))
- **Unified package** — trigger + binding in one package ([ADR-005](https://github.com/yeongseon/azure-functions-db-python/blob/main/docs/23-ADR-005-unified-package-design.md))
- **Python wrapper, not native extension** — Python decorators over the timer trigger instead of a .NET Azure Functions extension ([ADR-006](https://github.com/yeongseon/azure-functions-db-python/blob/main/docs/27-ADR-006-no-native-extension.md))
- **Async transaction via pinned worker thread** — `async with writer.transaction()` pins the transaction to a single worker thread instead of adding native async drivers ([ADR-007](https://github.com/yeongseon/azure-functions-db-python/blob/main/docs/29-ADR-007-async-writer-transaction.md))

## Duplicate Handling

This package provides **at-least-once** delivery for the polling trigger. Duplicates may occur during process crashes, lease transitions, or checkpoint commit failures. Handlers must be idempotent. Recommended patterns:

- Use the row primary key (`event.pk`) plus `event.cursor` as a deduplication key in your sink.
- Wrap downstream writes in a transaction with a unique constraint that you can swallow.
- For batch writes, prefer upsert (`action="upsert"` with `conflict_columns=...`) over plain insert.

See [Semantics — Duplicate Windows](https://github.com/yeongseon/azure-functions-db-python/blob/main/docs/03-semantics.md#13-duplicate-and-reprocessing-windows) for the full guarantee model and the windows in which duplicates can be observed. See [Polling Runtime & Failure Scenarios](https://github.com/yeongseon/azure-functions-db-python/blob/main/docs/24-polling-runtime-semantics.md) for tick lifecycle, lease tuning, and recovery procedures, and the [Production Checklist](https://github.com/yeongseon/azure-functions-db-python/blob/main/docs/26-polling-production-checklist.md) for pre-deployment verification.

## Documentation

</details>

- Full docs: [yeongseon.dev/azure-functions-python/db](https://yeongseon.dev/azure-functions-python/db/)
- Examples: `examples/`
- [Architecture](https://github.com/yeongseon/azure-functions-db-python/blob/main/docs/02-architecture.md)
- [Semantics](https://github.com/yeongseon/azure-functions-db-python/blob/main/docs/03-semantics.md)
- [Python API Spec](https://github.com/yeongseon/azure-functions-db-python/blob/main/docs/04-python-api-spec.md)
- [Adapter SDK](https://github.com/yeongseon/azure-functions-db-python/blob/main/docs/05-adapter-sdk.md)

> **Canonical sources.** The numbered specs and ADRs (`docs/00-*` … `docs/28-*`) are canonical for design and the API contract — [`docs/04-python-api-spec.md`](https://github.com/yeongseon/azure-functions-db-python/blob/main/docs/04-python-api-spec.md) is authoritative. The standard site pages and the auto-generated API reference are derivations. When behavior changes, update `04-python-api-spec.md` first, then the user-facing pages.

## Ecosystem

Part of the **Azure Functions Python DX Toolkit**:

| Package | Role |
|---------|------|
| [azure-functions-openapi-python](https://github.com/yeongseon/azure-functions-openapi-python) | OpenAPI spec generation and Swagger UI |
| [azure-functions-validation-python](https://github.com/yeongseon/azure-functions-validation-python) | Request/response validation and serialization |
| **azure-functions-db-python** | SQLAlchemy-powered DB integration helpers (poll-based pseudo trigger, input/output/client injection) |
| [azure-functions-langgraph-python](https://github.com/yeongseon/azure-functions-langgraph-python) | LangGraph deployment adapter for Azure Functions |
| [azure-functions-scaffold-python](https://github.com/yeongseon/azure-functions-scaffold-python) | Project scaffolding CLI |
| [azure-functions-logging-python](https://github.com/yeongseon/azure-functions-logging-python) | Structured logging and observability |
| [azure-functions-doctor-python](https://github.com/yeongseon/azure-functions-doctor-python) | Pre-deploy diagnostic CLI |
| [azure-functions-cookbook-python](https://github.com/yeongseon/azure-functions-cookbook-python) | Dogfood examples — runnable recipes that exercise the full toolkit |

## For AI Coding Assistants

This repository includes `llms.txt` and `llms-full.txt` in the root directory.
These files provide comprehensive package and API information optimized for LLM context windows.

- **`llms.txt`** — Quick reference with core API, installation, and quick-start example
- **`llms-full.txt`** — Complete reference with full signatures, patterns, design principles, and ecosystem context

Use these files to get better context when working with this package in AI-assisted coding environments.

## Contributing

Contributions are welcome. The [Contributing Guide](https://github.com/yeongseon/azure-functions-db-python/blob/main/CONTRIBUTING.md) covers local setup, the checks to run, and the pull request workflow.

Looking for something to work on?

- [Good first issue](https://github.com/yeongseon/azure-functions-db-python/labels/good%20first%20issue): small, self-contained starter tasks.
- [Help wanted](https://github.com/yeongseon/azure-functions-db-python/labels/help%20wanted): tasks that may need more familiarity with this codebase or Azure Functions.

Please comment on an issue to request assignment before you open a pull request. Either list can be empty at any time, so bug reports and small documentation suggestions are always welcome too.

## Disclaimer

This project is an independent community project and is not affiliated with,
endorsed by, or maintained by Microsoft.

Azure and Azure Functions are trademarks of Microsoft Corporation.

## License

MIT
