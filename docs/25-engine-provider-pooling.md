# EngineProvider Lifecycle & SQLAlchemy Pooling Guidance

!!! warning "Experimental; main and PyPI differ"
    Guidance is not a production-readiness claim. This page describes the
    checked-in implementation. The [published-wheel quickstart](getting-started.md)
    uses an explicit provider so it does not depend on main-only default sharing.

## Connection lifecycle

```mermaid
flowchart TD
    A[Invocation] --> B[Resolve configuration]
    B --> C[Lazy engine lookup]
    C --> D[Pool checkout]
    D --> E[Read or transaction]
    E --> F[Commit or rollback writes]
    F --> G[Return connection]
    G --> H[Close client; retain shared engine]
```

Engine creation and physical connection acquisition are different events:
`get_engine()` caches an Engine; SQLAlchemy opens/checks out connections as work
requires them. Table reflection can also require a connection before a query.

| Boundary | Verified implementation |
| --- | --- |
| Initialization | Reader/writer initialize lazily. `EngineProvider.get_engine` serializes creation with a lock and caches by configuration. |
| Acquire / release | Reads and `SqlAlchemySource.fetch` use `engine.connect()` context managers; connections close after the operation. |
| Ordinary writes | `DbWriter._execution_scope` uses `engine.begin()`: one transaction per write call, not per handler. |
| Explicit grouping | `DbWriter.transaction()` acquires one connection and begins once; normal exit commits, an escaping exception rolls back, then the connection closes. |
| Output | `DbOut.set()` writes immediately through a temporary writer. Returning or later raising in the handler is not a shared transaction boundary. |
| Cleanup | Borrowed engines are retained. Clients without a provider dispose their owned engines on close; a provider's owner calls `dispose_all()`. |
| Retry | Reader/writer connection or SQL errors propagate; there is no automatic database-operation replay. Polling's optional `RetryPolicy` retries handler attempts, not arbitrary SQL writes. |

Source evidence: `core/engine.py`, `binding/reader.py`,
`binding/writer.py` (`transaction`, `_execution_scope`, `close`),
`decorator/out.py` and `adapter/sqlalchemy.py`. Tests:
`tests/test_shared_core.py`, `tests/test_binding_writer.py` and
`tests/test_source_engine_config.py`. The existing
[poller ownership note](32-poller-engine-ownership.md) records source-specific
pool settings and reflection-failure cleanup.

In serverless deployments, **each worker and each instance has its own pools**.
For QueuePool, budget roughly `instances × workers × engines × (pool_size +
max_overflow)` as a possible peak, leaving headroom for other clients and
administration. Different configs can create additional pools even for one URL.
Reuse reduces repeated initialization; it does not cap fleet-wide connections.

- `pool_size` and `max_overflow` bound each QueuePool's concurrent demand.
- `pool_timeout` limits waiting for a checkout, not SQL statement duration.
- `pool_pre_ping` detects stale connections at checkout, not a disconnect during
  a transaction; it cannot safely replay application side effects.
- `pool_recycle` replaces aged connections on checkout, not while held.
- Driver connection/statement timeouts are separate; choose values and option
  names for the actual driver and database, not a generic cloud default.

See [SQLAlchemy pooling](https://docs.sqlalchemy.org/en/20/core/pooling.html).
Before remote access, review the existing
[passwordless Azure SQL example](examples/managed_identity_mssql.md).
No cloud resources were called for this documentation verification.

This page documents how `azure-functions-db` creates, caches, and reuses
SQLAlchemy engines, and gives recommended pool settings for Azure Functions
workloads.

If you have ever asked **"is my SQLAlchemy engine being created on every
invocation?"** or **"why am I getting stale connection errors after the
Function App has been idle?"** — start here.

---

## 1. Why this matters in Azure Functions

Azure Functions reuses Python worker processes across **warm** invocations.
SQLAlchemy engines and their connection pools therefore survive multiple
handler executions:

- The first invocation pays the cost of building the engine and checking out
  its first connection.
- Subsequent warm invocations can reuse the engine and pool. A checkout may
  still open or replace a physical connection, including DNS and TLS work.
- A cold start (new worker, scale-out, idle eviction, redeploy) builds a
  fresh engine.

This is the behaviour `azure-functions-db` relies on. To make sharing
explicit and safe, the package exposes [`EngineProvider`](#3-engineprovider).

---

## 2. Engine lifetime across warm invocations

### Without an explicit `EngineProvider`

If you do **not** pass an `engine_provider` to an input or output decorator,
the decorator uses a package-level default provider:

```python
@db.input("rows", url="%DB_URL%", query="SELECT * FROM users")
def list_users(rows): ...

@db.output("out", url="%DB_URL%", table="orders")
def write_order(out): ...
```

In the snippet above, both decorators resolve the same connection config to
the same cached engine for the lifetime of the worker process. Per-invocation
`DbReader` and `DbWriter` objects close without disposing that shared engine.

Imperative `DbReader`, `DbWriter`, and `SqlAlchemySource` instances still own
an engine when constructed without a provider. Their engine lives for that
instance's lifecycle and is disposed by `close()` / `dispose()`. Pass an
explicit provider when separate imperative instances should share a pool.

This is fine for small apps. For functions that fan out to many bindings on
the same database, you want a single shared engine; that is what
`EngineProvider` is for.

### With `EngineProvider`

```python
from azure_functions_db import EngineProvider

engine_provider = EngineProvider()

@db.input("rows", url="%DB_URL%", query="SELECT * FROM users",
          engine_provider=engine_provider)
def list_users(rows): ...

@db.output("out", url="%DB_URL%", table="orders",
           engine_provider=engine_provider)
def write_order(out): ...
```

Both bindings now resolve to the **same** engine instance. The pool is
shared, idle connections count once, and `engine_kwargs` is applied
consistently across bindings.

### When does the engine die?

| Event | Engine fate |
|---|---|
| Warm invocation | Reused — same instance, same pool |
| Process exit (scale-in, idle eviction, redeploy) | Engine and pool dropped with the process |
| `engine_provider.dispose_all()` called | All cached engines disposed; next access rebuilds |
| Source `engine_kwargs` change at runtime | New cache key → new engine; old engine remains until process exit (see [§3.2](#32-cache-key)) |

`EngineProvider` registers `dispose_all()` with `atexit` as best-effort
graceful-process cleanup. Forced termination does not guarantee that hook runs;
tests and custom lifecycle owners should still dispose explicitly.

---

## 3. `EngineProvider`

### 3.1 Engine caching

`EngineProvider` is an in-process, thread-safe cache of SQLAlchemy engines.

- Calling `get_engine(config)` returns the cached engine for that config, or
  creates one on the first call.
- Engine construction is serialized under a single `threading.Lock`, so
  concurrent first-call requests will not double-build the engine.
- The cache lives for the lifetime of the `EngineProvider` instance — by
  convention, module-level so it spans the worker process lifetime.

### 3.2 Cache key

Two `DbConfig` values resolve to the **same** cached engine if and only if
all of the following match exactly:

| Field | Notes |
|---|---|
| `connection_url` | After `%ENV_VAR%` resolution. Two configs that resolve to the same URL share an engine. |
| `pool_size` | Default `5`. |
| `pool_recycle` | Default `3600` (seconds). |
| `echo` | Default `False`. |
| `connect_args` | Compared by JSON-normalized contents. |
| `engine_kwargs` | Compared by JSON-normalized contents. |

Any difference in the above produces a **separate** engine. In particular,
adding a single `engine_kwargs` key (e.g. `pool_pre_ping=True`) on one
binding while leaving it off on another **builds two engines for the same
URL**. Keep `engine_kwargs` consistent across bindings that should share a
pool.

> **Tip:** if a binding accidentally creates its own engine when you expected
> sharing, dump the resolved configs side-by-side and look for a mismatched
> `engine_kwargs` key. The cache key is exactly the JSON shown by
> `EngineProvider._cache_key(config)`.

### 3.3 Disposal

`EngineProvider.dispose_all()` clears the cache and calls `engine.dispose()`
on every cached engine. Use it in tests and in custom shutdown paths. You do
**not** need to call it on every invocation — Azure Functions tears the
process down for you.

### 3.4 Percent-encoded values in connection URLs

`%NAME%` is the only token the package expands, and it expands it **once**,
when `DbConfig`/`url=` is resolved. A URL-encoded byte is exactly two hex
digits (`%40` for `@`, `%2F` for `/`, `%25` for `%`), so it never matches the
token pattern (a token name must start with a letter or underscore). The
resolved URL is handed to SQLAlchemy unchanged; the driver-level credentials
are decoded once, by SQLAlchemy.

Synthetic example (no real credentials; the user is `app@example` and the
secret is `s3/cr@t%`):

| Stage | Value |
|---|---|
| Template | `postgresql+psycopg://app%40example:s3%2Fcr%40t%25@%DB_HOST%:5432/orders` |
| `DB_HOST` | `db.example.invalid` |
| Effective URL | `postgresql+psycopg://app%40example:s3%2Fcr%40t%25@db.example.invalid:5432/orders` |
| Masked for logs | `postgresql+psycopg://app%40example:***@db.example.invalid:5432/orders` |

Rules of thumb:

- Encode reserved characters in the user and password yourself; do not also
  write them as `%TOKEN%`.
- An environment-variable **value** is never expanded a second time, even if
  it contains text shaped like `%OTHER%` or like a percent-escape.
- Use `%%` for a literal percent sign outside an encoded byte.
- Never log the raw URL; use
  `sqlalchemy.engine.make_url(url).render_as_string(hide_password=True)`.

The runnable offline demo is
[`examples/percent_encoded_url.py`](https://github.com/yeongseon/azure-functions-db-python/blob/main/examples/percent_encoded_url.py)
(`pip install -e .` then `python examples/percent_encoded_url.py`); it never
connects to a database. The regression tests live in
`tests/test_percent_encoded_url_example.py` and use a mocked `create_engine`
so no driver or server is required.

### 3.5 Reuse and separation across configurations (runnable)

One module-level `EngineProvider` can serve several independent databases.
`examples/engine_provider_reuse.py` uses two temporary SQLite files:

- **Reuse:** equal `DbConfig` values (same URL and options, §3.2) return the same
  engine, so a reader and a writer for database A use one pool.
- **Separation:** a different URL, or the same URL with different `engine_kwargs`,
  returns a different engine. Rows written through database A's config are never
  visible through database B's.
- **Ownership:** a `DbReader`/`DbWriter` created with `engine_provider=` never disposes
  the provider's engine when it closes; the provider owns the engines and
  `dispose_all()` is the cleanup. Readers and writers created *without* a provider own
  a private engine and dispose it themselves.
- **Warm invocations:** keep the provider at module level and build a short-lived
  reader/writer per invocation; the engine is reused while the worker process is warm.

The engine cache lives in one worker process. `EngineProvider` does not share a pool
across Azure Functions workers or scale-out instances, and a warm process may be
recycled at any time, so never rely on a pooled connection surviving between
invocations.

```bash
pip install -e .
python examples/engine_provider_reuse.py
python -m pytest tests/test_engine_provider_reuse_example.py --no-cov -q
```

Source:
[`examples/engine_provider_reuse.py`](https://github.com/yeongseon/azure-functions-db-python/blob/main/examples/engine_provider_reuse.py).

---

## 4. Recommended pool settings for serverless

The main defaults are `pool_size=5`, `pool_recycle=3600`, `pool_pre_ping` unset.
The following is an **illustrative configuration**, not a certified
production preset; validate the driver-specific options and fleet connection
budget before using it. Published 0.9.1 decorators accept `db_config=`; older
installed versions can differ, so inspect their signatures before using it.

```python
from azure_functions_db import DbConfig, EngineProvider

config = DbConfig(
    connection_url="%DB_URL%",
    pool_size=5,                # one engine per worker; total = pool_size * worker_count
    pool_recycle=1800,          # 30 min — below most managed-DB idle timeouts
    connect_args={
        "connect_timeout": 10,  # driver-level TCP / login timeout (seconds)
    },
    engine_kwargs={
        "pool_pre_ping": True,  # detect stale connections before use
        "max_overflow": 10,     # short bursts above pool_size during fan-out
        "pool_timeout": 30,     # wait at most 30s for a free connection
    },
)
```

> `DbConfig` exposes `connect_args` as a dedicated field. Prefer it over
> nesting `connect_args` inside `engine_kwargs`: the latter is rejected with
> `ConfigurationError` so conflicting settings cannot be silently selected.

### 4.1 `pool_pre_ping=True`

**Recommended for every managed database.** Azure Database for PostgreSQL,
Azure Database for MySQL, Azure SQL, and most cloud-managed databases close
idle connections after a server-side timeout (often 4–30 minutes). Without
`pool_pre_ping`, the next checkout from a recycled-but-idle connection will
raise a connection error on the first query.

`pool_pre_ping=True` issues a cheap `SELECT 1` (or driver equivalent) when
checking out a connection and transparently reconnects if it has been
closed.

The cost is a single round-trip per checkout. On Azure Functions, where
idle gaps are common, this is almost always worth paying.

### 4.2 `pool_recycle`

`pool_recycle` is the **client-side** maximum age (seconds) for a pooled
connection. SQLAlchemy will discard and re-open any connection older than
this on next checkout, regardless of whether the server still considers it
alive.

Set it below the timeout configured on your database, proxy, or firewall.
Those values vary by service, SKU, driver, and operator configuration; inspect
the deployed system rather than copying an uncited platform number.

`pool_recycle` complements `pool_pre_ping` — recycle drops stale connections
proactively, pre-ping catches the rest. Use both.

### 4.3 `pool_size` and `max_overflow`

In Azure Functions, **the effective concurrent connection count is roughly
`pool_size × number_of_workers`**. The Functions Python worker pool size and
host instance count are controlled by host settings, not by your code.

- `pool_size` (default `5`) — connections kept open after use. Cheap to
  size moderately.
- `max_overflow` (SQLAlchemy default `10`) — extra connections opened above
  `pool_size` under burst load. These are closed when returned.
- `pool_timeout` (SQLAlchemy default `30`) — how long a request waits for a
  free connection before raising `TimeoutError`.

Sizing rule of thumb:

```text
max_db_connections_consumed_by_app
  ≈ (pool_size + max_overflow) × max_function_app_instances × workers_per_instance
```

Stay well below your database's configured `max_connections` ceiling and
account for every Function host process that can create a pool.

For most polling triggers a single worker only needs 1–2 active connections
per binding. Defaults are fine. Increase `max_overflow` only if you see
`QueuePool limit of size N overflow N reached` warnings under burst.

### 4.4 SQLite and local-test behaviour

SQLite defaults differ from managed-DB defaults:

- SQLAlchemy 2.0 synchronous pysqlite uses `SingletonThreadPool` for an
  in-memory URL by default. Each thread therefore gets a distinct connection
  and a distinct in-memory database.
- File-based SQLite uses `QueuePool` by default in SQLAlchemy 2.0.
- The file-based dialect normally sets `check_same_thread=False`. For an
  intentionally shared in-memory database, explicitly choose `StaticPool` and
  `connect_args={"check_same_thread": False}`.
- `pool_pre_ping=True` is harmless on SQLite and can stay enabled.

For tests, a typical config is:

```python
DbConfig(
    connection_url="sqlite:///:memory:",
    connect_args={"check_same_thread": False},
    engine_kwargs={"poolclass": StaticPool},
)
```

Runnable offline recipe: [`examples/sqlite_staticpool.py`](https://github.com/yeongseon/azure-functions-db-python/blob/main/examples/sqlite_staticpool.py)
builds that config through an `EngineProvider`, writes one row, runs two
sequential reads against the same in-memory database, and then calls
`dispose_all()` in a `finally` block. After `dispose_all()` the next
`get_engine()` for the same config is a new engine over an **empty** database,
because the in-memory data lived in the disposed connection.

```bash
pip install -e .
python examples/sqlite_staticpool.py
python -m pytest tests/test_sqlite_staticpool_example.py --no-cov -q
```

`StaticPool` is a local-demo and test tool, not a production pool: it holds one
connection, so work is serialised and it is not suited to concurrent threads.
Each Azure Functions worker process builds its own engine, so nothing about it
carries over to Azure Functions scale-out. For a real database use the
`QueuePool` guidance in §4.1-4.3.

These defaults were verified with SQLAlchemy 2.0.50 on 2026-10-16. See
[SQLite threading/pooling behavior](https://docs.sqlalchemy.org/en/20/dialects/sqlite.html#threading-pooling-behavior)
and [connection pooling](https://docs.sqlalchemy.org/en/20/core/pooling.html).

---

## 5. Per-dialect `engine_kwargs` snippets

### 5.1 PostgreSQL (psycopg)

```python
DbConfig(
    connection_url="postgresql+psycopg://user:pass@host:5432/db",
    pool_size=5,
    pool_recycle=1800,
    connect_args={
        "connect_timeout": 10,                        # TCP connect timeout (s)
        "options": "-c statement_timeout=30000",      # 30s server-side query timeout
    },
    engine_kwargs={
        "pool_pre_ping": True,
        "max_overflow": 10,
        "pool_timeout": 30,
    },
)
```

### 5.2 MySQL (PyMySQL)

```python
DbConfig(
    connection_url="mysql+pymysql://user:pass@host:3306/db",
    pool_size=5,
    pool_recycle=1800,
    connect_args={
        "connect_timeout": 10,
        "read_timeout": 30,
        "write_timeout": 30,
    },
    engine_kwargs={
        "pool_pre_ping": True,
        "max_overflow": 10,
        "pool_timeout": 30,
    },
)
```

### 5.3 SQL Server / Azure SQL (pyodbc)

```python
DbConfig(
    connection_url=(
        "mssql+pyodbc://user:pass@host:1433/db"
        "?driver=ODBC+Driver+18+for+SQL+Server"
        "&Encrypt=yes&TrustServerCertificate=no"
    ),
    pool_size=5,
    pool_recycle=1500,
    connect_args={
        "timeout": 10,                       # login timeout (s)
    },
    engine_kwargs={
        "pool_pre_ping": True,
        "max_overflow": 10,
        "pool_timeout": 30,
        "fast_executemany": True,            # bulk insert acceleration
    },
)
```

> SQL Server with `fast_executemany=True` requires homogeneous parameter
> types per `executemany` call. The `DbOut` writer batches by the same
> dict shape, so this is safe for our bindings.

---

## 6. Operational checklist

Before promoting a Function App to production:

- [ ] Use a **module-level** `EngineProvider` and pass it to every binding /
      `SqlAlchemySource` that targets the same database.
- [ ] Keep `engine_kwargs` **identical** across bindings that should share a
      pool (otherwise the cache key splits and you build extra engines).
- [ ] Set `pool_pre_ping=True` for managed databases.
- [ ] Set `pool_recycle` below your database's server-side idle timeout.
- [ ] Confirm `(pool_size + max_overflow) × instance_count × workers` stays
      well below the database's `max_connections`.
- [ ] On SQLite, do not rely on `pool_size`; pass
      `connect_args={"check_same_thread": False}` if you access from
      multiple threads.
- [ ] If you orchestrate disposal manually (tests, custom shutdown), call
      `engine_provider.dispose_all()`.

---

## 7. See Also

- [Architecture](02-architecture.md) — where `EngineProvider` sits in the
  component diagram.
- [Polling Runtime & Failure Scenarios](24-polling-runtime-semantics.md) —
  pool tuning interacts with `lease_ttl_seconds` and handler duration.
- [SQLAlchemy 2.0 — Connection Pooling](https://docs.sqlalchemy.org/en/20/core/pooling.html)
- [SQLAlchemy 2.0 — Engine Configuration](https://docs.sqlalchemy.org/en/20/core/engines.html)
