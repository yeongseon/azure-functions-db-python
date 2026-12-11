---
description: Run a no-cloud SQLite quickstart with the published Azure Functions DB package to exercise input and output wrappers without a Functions host.
---

# Getting Started

!!! warning "Experimental — not production-ready"
    APIs and behavior may change. This walkthrough exercises Python wrappers,
    not native Azure Functions binding extensions or a deployed Functions host.

## Prerequisites

Use Python 3.11–3.14. SQLite is included with Python: no cloud account, database
server, Docker, Azurite or Azure Functions Core Tools is needed for this first run.

## Step 1: Install the package

Create a fresh virtual environment in an empty working directory:

```bash
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install "azure-functions-db==0.9.1"
```

On Windows, activate with `.venv\Scripts\Activate.ps1` instead.
This example was executed with the **published PyPI 0.9.1** distribution on
Python 3.11.15, with SQLAlchemy 2.1.10. At verification on 2026-12-08,
GitHub's latest release and PyPI's latest installable version both matched
0.9.1. A GitHub tag alone is not proof of package availability on PyPI.
The [source-generated API reference](api.md) describes main, not necessarily
this installed distribution. See [Installation](installation.md).

## Step 2: Add an input binding

Save the complete script below as `quickstart.py`. It prepares the database,
defines an input-style reader and an output-style writer, and invokes both.
**It drops and recreates only `users` in `quickstart.db` in the current directory**;
use a disposable directory, not an existing application database.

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

### Why this works

`@db.input` executes the parameterized query and injects a list of row dictionaries.
You invoke `list_users()` without supplying the injected argument. The explicit
provider shares the engine between these two wrappers and is disposed at script
exit, not after each operation. SQLite here proves local SQL behavior, not
durable storage or scale-out safety in Azure.

## Step 3: Add an output binding

<a id="why-this-works_1"></a>

The complete script already includes it: `create_user()` calls `out.set(...)`.
The write happens **at that call**, not when the function returns. Returning
`"Created"` is independent of the write. A handler exception after a completed
write does not automatically undo it. For transaction boundaries, read
[Binding Semantics](22-binding-semantics.md) and
[connection lifecycle](25-engine-provider-pooling.md#connection-lifecycle).

## Step 4: Run your app locally

Invoke the wrappers directly:

```bash
python quickstart.py
```

Captured stdout from the published package (no warnings):

```text
azure-functions-db 0.9.1
Created
[{'id': 1, 'name': 'Ada'}]
```

Rerunning is safe in this disposable directory because the script recreates its
table. You have now verified install, schema creation, output, input and actual
invocation without using Azure.

## Step 5: Test with curl

The standalone script does not expose an HTTP endpoint, so there is nothing to
call with curl yet. For the next step, use the existing
[HTTP input example](examples/input_binding.md) and
[HTTP output example](examples/output_binding.md). These require an actual
Functions app and host; their HTTP responses are **not** claimed as evidence
from this standalone run.

### Decorator order

In a Functions v2 app, the native host trigger (such as `@app.route`) is outermost
and `@db.input` / `@db.output` is closest to the handler. The DB decorators are
Python wrappers, not bindings registered with the host. Prefer
[Microsoft's official Azure SQL bindings](https://learn.microsoft.com/azure/azure-functions/functions-bindings-azure-sql)
if they cover your Azure SQL / SQL Server scenario.

## Optional: Client injection for complex operations

See [Client Injection](examples/client_injection.md) and
[EngineProvider & Pooling](25-engine-provider-pooling.md). Before connecting a
serverless app to a remote database, budget connections across workers and
instances; engine reuse is only inside one process. For passwordless Azure SQL,
see the existing [managed identity example](examples/managed_identity_mssql.md).
That remote setup was not executed for this quickstart.
For PostgreSQL, read the [Entra verification boundary](25-engine-provider-pooling.md#postgresql-entra-verification-boundary)
before adapting authentication; it is not a verified Azure login recipe.
For async handlers, read [executor capacity](25-engine-provider-pooling.md#async-execution-and-executor-capacity)
before adding concurrent database calls.

## Optional: Trigger for change detection

Polling is a separate path: it needs a real timer trigger, a source and a
checkpoint/lease store. Read [Polling Runtime & Failure Scenarios](24-polling-runtime-semantics.md)
before the [trigger example](examples/trigger.md). It is not exactly-once or CDC.
Source preconditions and duplicate handling remain your responsibility.

## Troubleshooting checkpoints

- `ModuleNotFoundError`: activate the environment where you installed the package.
- `no such table`: run the complete script from one working directory; the SQLite
  URL is relative to that directory.
- An installed signature differs from the API reference: check your installed
  distribution; source/main and PyPI can differ.
- Do not use the SQLite file as a shared production database in a scaled-out app.

See [Troubleshooting](troubleshooting.md) for the existing detailed diagnostics.

## Next steps

- [Database verification matrix](30-database-operation-support.md): distinguish
  dialect availability from tested operations.
- [Architecture](02-architecture.md): understand wrappers versus polling.
- [API Reference](api.md): main's signatures; verify against your installed package.
