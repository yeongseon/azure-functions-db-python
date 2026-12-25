# Python API Spec

## 1. Design Goals

- Should integrate naturally with Azure Functions Python v2.
- Users should focus on handlers rather than DB polling orchestration.
- Simple cases should be completable in under 10 lines.
- Advanced users should be able to exercise fine-grained control via the imperative API.

## 2. Surface API

Host/database identity changes may reject existing checkpoints. Follow the
[source fingerprint migration procedure](35-source-fingerprint-migration.md)
instead of disabling the check or silently reusing another dataset's cursor.

### Normalizer configuration

`PollTrigger` infers cursor and primary-key columns from source attributes when
`normalizer` is omitted or is the exported `default_normalizer`. Without those
attributes, supply `make_normalizer(cursor_column=..., pk_columns=...)` or a
custom callable. Explicit `default_normalizer` without source metadata raises
`ConfigurationError` at construction.

Direct `default_normalizer(record, descriptor)` calls cannot infer columns:
`SourceDescriptor` contains only identity fields. They now raise
`ConfigurationError` rather than produce events with no checkpoint cursor.
`PollRunner` also rejects the unconfigured default at construction; give it a
factory-created normalizer. This is an intentional incompatible correction.
See [migration instructions](33-default-normalizer-migration.md).

### 2.1 Recommended Approach: Helper + Azure Schedule Decorator

```python
import os

import azure.functions as func
from azure.storage.blob import ContainerClient
from azure_functions_db import PollTrigger, SqlAlchemySource, BlobCheckpointStore

app = func.FunctionApp()

source = SqlAlchemySource(
    url="%ORDERS_DB_URL%",
    table="orders",
    schema="public",
    cursor_column="updated_at",
    pk_columns=["id"],
)

orders_trigger = PollTrigger(
    name="orders",
    source=source,
    checkpoint_store=BlobCheckpointStore(
        container_client=ContainerClient.from_connection_string(
            conn_str=os.environ["AzureWebJobsStorage"],
            container_name="db-state",
        ),
        source_fingerprint=source.source_descriptor.fingerprint,
    ),
    batch_size=100,
)

@app.function_name(name="orders_poll")
@app.schedule(schedule="0 */1 * * * *", arg_name="timer", use_monitor=True)
def orders_poll(timer: func.TimerRequest) -> None:
    orders_trigger.run(timer=timer, handler=handle_orders)

def handle_orders(events, context):
    for event in events:
        print(event.pk, event.after)
```

### 2.2 Decorator API (DbBindings)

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
        print(event.pk, event.after)
```

The `DbBindings` class provides Azure Functions-style decorators:

- **`trigger`** — pseudo-trigger wrapping `PollTrigger` for change detection
- **`input`** — data injection (injects query results directly)
- **`output`** — injects `DbOut`; call `.set()` to write explicitly
- **`inject_reader`** / **`inject_writer`** — client injection (imperative escape hatches)

Internally, decorators manage `__signature__` to hide injected parameters from the Azure runtime. Decorator order contract: Azure decorators outermost. See [Ordering](02-architecture.md#ordering) for the other decorators.

## 3. Core Types

### SourceAdapter extension contract

`azure_functions_db.trigger.SourceAdapter` exposes a `source_descriptor`
property returning `SourceDescriptor`, and
`fetch(cursor: CursorValue | None, batch_size: int) -> Sequence[RawRecord]`.
It does not define lifecycle or capability methods. Custom sources are
experimental, not shipped non-SQL backend support. See the
[executable protocol example](05-adapter-sdk.md) for ordering, normalization
and checkpoint responsibilities. `SqlAlchemySource` is the maintained built-in
implementation; it conforms structurally rather than inheriting the protocol.

### 3.1 PollTrigger
```python
class PollTrigger:
    def __init__(
        self,
        *,
        name: str,
        source: SourceAdapter,
        checkpoint_store: StateStore,
        batch_size: int = 100,
        max_batches_per_tick: int = 1,
        lease_ttl_seconds: int = 120,
        retry_policy: RetryPolicy | None = None,
    ): ...

    def run(self, *, timer: object, handler: Callable[..., Any]) -> int: ...
```

### 3.2 SqlAlchemySource
```python
class SqlAlchemySource:
    def __init__(
        self,
        *,
        url: str,
        db_config: DbConfig | None = None,
        table: str | None = None,
        schema: str | None = None,
        query: str | None = None,
        cursor_column: str,
        pk_columns: list[str],
        where: str | None = None,
        parameters: dict[str, object] | None = None,
        strategy: str = "cursor",
        operation_mode: str = "upsert_only",
        cursor_types: list[type] | None = None,
    ): ...
```

Constructors and binding decorators accept exactly one of `url` or
`db_config`. `url` preserves the default engine configuration. `db_config`
propagates the complete connection, pool, and engine settings to the engine
actually used by the binding/source. With an `EngineProvider`, equal effective
configs share an engine and distinct configs remain isolated. Provider engines
are borrowed; engines created without a provider are owned by the instance.

Checkpoint cursor parts are persisted as JSON scalars. In table mode,
`SqlAlchemySource` restores those parts to the Python types declared by the
reflected cursor and primary-key columns before binding them to a query. This
preserves `datetime` (including microseconds and any existing UTC offset),
`Decimal`, and `UUID` ordering across checkpoint reloads. A timezone-aware
checkpoint is rejected for a naive `DateTime` column, and vice versa; the
source never invents a timezone.

Raw-query mode has no reflected column metadata. Set `cursor_types` in
`(cursor_column, *pk_columns)` order when a checkpoint part needs typed query
binding, for example `cursor_types=[datetime, int]`. Omitting it preserves the
legacy JSON-scalar binding contract. Invalid or ambiguous conversions raise
`FetchError` before handler invocation and checkpoint advancement.

### 3.3 PollContext
```python
@dataclass
class PollContext:
    poller_name: str
    invocation_id: str
    batch_id: str
    lease_owner: str
    checkpoint_before: dict
    checkpoint_after_candidate: dict | None
    tick_started_at: datetime
    source_name: str
```

Both checkpoint dictionaries on `PollContext` are observational snapshots.
They are deep copies of runner-owned state: handlers may inspect them, but
mutating either dictionary or a nested value cannot override the checkpoint
that the runner commits. Application-controlled acknowledgements and partial
batch checkpoint overrides are not part of this API.

### 3.4 RowChange
```python
@dataclass
class RowChange:
    event_id: str
    op: str                       # insert | update | upsert | delete | unknown
    source: SourceDescriptor
    cursor: CursorValue
    pk: dict[str, object]
    before: dict[str, object] | None
    after: dict[str, object] | None
    metadata: dict[str, object]
```

## 4. Handler Rules

Supported signatures:

```python
def handler(events): ...
def handler(events, context): ...
```

> **Note**: Async handlers are not supported. The `trigger` decorator rejects them
> at decoration time by raising `ConfigurationError` (`src/azure_functions_db/decorator.py`); as a defensive
> runtime guard, `PollTrigger.run()` also raises `TypeError` if it is ever handed an
> async callable (`src/azure_functions_db/trigger/poll.py`). Async support may be added in a future version.

The runtime also rejects any awaitable returned by an otherwise synchronous
function, callable object, partial, or decorator wrapper. Such a return value
means the handler work has not completed, so the batch is failed before metrics
or checkpoint acknowledgement. Newly created coroutine objects are closed to
avoid resource warnings; externally managed tasks and futures are not cancelled.

Rules:
- `events` may be empty. Default behavior is **empty batch skip**.
- If the handler raises an exception, the batch is treated as failed.
- Handlers should be idempotent whenever possible.

## 5. Source Definition Modes

### 5.1 Table Mode
- table
- schema
- cursor_column
- pk_columns

### 5.2 Query Mode
- query
- cursor_column alias
- pk column alias
- parameterized query

### 5.3 Outbox Mode
- table=`outbox_events`
- payload column
- status column (optional)

## 6. Recommended Default Settings

- `batch_size=100`
- `max_batches_per_tick=1`
- `lease_ttl_seconds=120`
- `use_monitor=True`
- `schedule=0 */1 * * * *` (every 1 minute)

## 7. Error Classification

```python
class PollerError(Exception): ...
class LeaseAcquireError(PollerError): ...
class SourceConfigurationError(PollerError): ...
class FetchError(PollerError): ...
class HandlerError(PollerError): ...
class CommitError(PollerError): ...
class LostLeaseError(PollerError): ...
class SerializationError(PollerError): ...
```

## 8. Future API

- Outbox strategy support
- Backfill mode
- Service Bus / Event Hub relay integration
- Pydantic model mapping for `trigger` events
- Partitioned polling

## 9. API Stability Policy

### Experimental
- CDC strategy
- relay mode
- dynamic partitioning

### Beta
- Pydantic mapping

### Stable Target
- PollTrigger
- SqlAlchemySource
- BlobCheckpointStore
- RowChange
- PollContext
- DbBindings (trigger, input, output, inject_reader, inject_writer)
- DbReader
- DbWriter

## 10. Binding API

### 10.1 DbReader (imperative input binding)

```python
from azure_functions_db import DbReader

reader = DbReader(url="%DB_URL%", table="users")
user = reader.get(pk={"id": user_id})  # single row
users = reader.query("SELECT * FROM users WHERE active = :active", params={"active": True})  # query
```

### 10.2 DbWriter (imperative output binding)

```python
from azure_functions_db import DbWriter

writer = DbWriter(url="%DB_URL%", table="processed_orders")
writer.insert(data={"id": 1, "status": "done"})
writer.upsert(data={"id": 1, "status": "done"}, conflict_columns=["id"])
writer.insert_many(rows=[...])
writer.upsert_many(rows=[...], conflict_columns=["id"])
```

### 10.3 Combined Trigger + Binding Example

Using the decorator API with `DbBindings` (data injection):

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
    schema="public",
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

Using the imperative API directly:

```python
import os

import azure.functions as func
from azure.storage.blob import ContainerClient
from azure_functions_db import PollTrigger, SqlAlchemySource, BlobCheckpointStore, DbWriter

app = func.FunctionApp()

source = SqlAlchemySource(
    url="%ORDERS_DB_URL%",
    table="orders",
    schema="public",
    cursor_column="updated_at",
    pk_columns=["id"],
)

orders_trigger = PollTrigger(
    name="orders",
    source=source,
    checkpoint_store=BlobCheckpointStore(
        container_client=ContainerClient.from_connection_string(
            conn_str=os.environ["AzureWebJobsStorage"],
            container_name="db-state",
        ),
        source_fingerprint=source.source_descriptor.fingerprint,
    ),
)

@app.function_name(name="orders_sync")
@app.schedule(schedule="0 */1 * * * *", arg_name="timer", use_monitor=True)
def orders_sync(timer: func.TimerRequest) -> None:
    orders_trigger.run(timer=timer, handler=handle_orders)

def handle_orders(events, context):
    writer = DbWriter(url="%ANALYTICS_DB_URL%", table="processed_orders")
    try:
        rows = [
            {"id": event.pk["id"], "status": "processed"}
            for event in events
        ]
        if rows:
            writer.upsert_many(rows=rows, conflict_columns=["id"])
    finally:
        writer.close()
```

### 10.4 DbReader Types

```python
class DbReader:
    def __init__(self, *, url: str, table: str | None = None, schema: str | None = None, engine_provider: EngineProvider | None = None): ...
    def get(self, *, pk: dict[str, object]) -> dict[str, object] | None: ...
    def query(self, sql: str, *, params: dict[str, object] | None = None) -> list[dict[str, object]]: ...
    def close(self) -> None: ...
    def __enter__(self) -> DbReader: ...
    def __exit__(self, exc_type, exc_val, exc_tb) -> None: ...
```

### 10.5 DbWriter Types

```python
class DbWriter:
    def __init__(self, *, url: str, table: str, schema: str | None = None, engine_provider: EngineProvider | None = None): ...
    def insert(self, *, data: dict[str, object]) -> None: ...
    def insert_many(self, *, rows: list[dict[str, object]]) -> None: ...
    def upsert(self, *, data: dict[str, object], conflict_columns: list[str]) -> None: ...
    def upsert_many(self, *, rows: list[dict[str, object]], conflict_columns: list[str]) -> None: ...
    def update(self, *, data: dict[str, object], pk: dict[str, object]) -> None: ...
    def delete(self, *, pk: dict[str, object]) -> None: ...
    def close(self) -> None: ...
    def __enter__(self) -> DbWriter: ...
    def __exit__(self, exc_type, exc_val, exc_tb) -> None: ...
```

Supported upsert dialects: PostgreSQL, SQLite, MySQL. Other dialects
raise ``ConfigurationError`` on upsert calls.

Thread Safety: Instances are **not** safe to share across concurrent threads
or async invocations. Create a separate ``DbWriter`` per function invocation.

### 10.6 Binding Error Classes

```python
class DbError(Exception): ...
class ConfigurationError(DbError): ...
class DbConnectionError(DbError): ...
class QueryError(DbError): ...
class WriteError(DbError): ...
```

### 10.7 Decorator API for Bindings (DbBindings)

The `DbBindings` class provides two styles of binding decorators:

#### input (data injection)

Injects actual query results into the handler parameter. Exactly one of `pk` or `query` must be provided.

```python
from azure_functions_db import DbBindings

db = DbBindings()

# Single row by primary key (static)
@db.input("user", url="%DB_URL%", table="users", pk={"id": 42})
def load_user(user: dict | None) -> None:
    if user:
        print(user["name"])

# Single row by primary key (dynamic — resolved from handler kwargs)
@db.input("user", url="%DB_URL%", table="users",
             pk=lambda req: {"id": req.params["id"]})
def get_user(req, user: dict | None) -> None:
    print(user)

# Multiple rows by SQL query
@db.input("users", url="%DB_URL%",
             query="SELECT * FROM users WHERE active = :active",
             params={"active": True})
def list_active(users: list[dict]) -> None:
    for user in users:
        print(user["email"])

# Dynamic query params
@db.input("users", url="%DB_URL%",
             query="SELECT * FROM users WHERE org_id = :org_id",
             params=lambda req: {"org_id": req.params["org_id"]})
def list_org_users(req, users: list[dict]) -> None:
    print(users)
```

Parameters:
- `pk`: `dict | Callable` — static or dynamic primary key (requires `table`)
- `query`: `str` — SQL query with `:name` placeholders
- `params`: `dict | Callable` — query parameters (only with `query`)
- `on_not_found`: `"none"` (default) or `"raise"` — behavior when pk lookup returns no row

#### output (explicit `DbOut.set()` injection)

Injects a `DbOut` instance into the named handler parameter. Call `.set()` to
write explicitly; the handler's return value is independent of the database
write.

```python
from azure_functions_db import DbBindings, DbOut

db = DbBindings()

# Insert (default) — pass a dict for one row or list[dict] for a batch
@db.output("out", url="%DB_URL%", table="orders")
def create_order(out: DbOut) -> str:
    out.set({"id": 1, "status": "pending", "total": 99.99})
    return "Created"

# Upsert — requires conflict_columns
@db.output("out", url="%DB_URL%", table="orders",
               action="upsert", conflict_columns=["id"])
def upsert_order(out: DbOut) -> str:
    out.set({"id": 1, "status": "shipped", "total": 99.99})
    return "Upserted"
```

`DbOut.set()` payload contract:
- `dict` → single-row write
- `list[dict]` → batch write; an empty list is an explicit no-op. For inserts,
  every row must contain the same set of columns or `WriteError` is raised
  before execution.

The handler may independently return any value required by its trigger, such
as an `HttpResponse`.

Parameters:
- `action`: `"insert"` (default) or `"upsert"`
- `conflict_columns`: required when `action="upsert"`

#### inject_reader / inject_writer (client injection)

Imperative escape hatches for complex operations. Inject `DbReader` / `DbWriter` instances.

```python
from azure_functions_db import DbBindings, DbReader, DbWriter

db = DbBindings()

@db.inject_reader("reader", url="%DB_URL%", table="users")
def complex_read(reader: DbReader) -> None:
    user = reader.get(pk={"id": 42})
    orders = reader.query("SELECT * FROM orders WHERE user_id = :uid", params={"uid": 42})

@db.inject_writer("writer", url="%DB_URL%", table="orders")
def complex_write(writer: DbWriter) -> None:
    writer.insert(data={"id": 1, "status": "pending"})
    writer.update(data={"status": "shipped"}, pk={"id": 1})
```

All decorators support sync and async handlers.  Instances are created fresh per
invocation and closed automatically in a `finally` block.

## 11. Shared Core API

### 11.1 DbConfig

```python
@dataclass(frozen=True)
class DbConfig:
    url: str
    table: str | None = None
    schema: str | None = None
```

### 11.2 EngineProvider (shared engine/pool management, lazy singleton per config)

```python
class EngineProvider:
    @classmethod
    def get_or_create(cls, config: DbConfig): ...

    @classmethod
    def dispose(cls, config: DbConfig) -> None: ...
```
