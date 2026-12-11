---
description: Explore experimental SQLAlchemy-based input, output, client injection, and timer-driven polling wrappers for Azure Functions Python v2.
---

# Azure Functions DB

SQLAlchemy-based database integration for **Azure Functions Python v2**:
binding-style Python decorators for reads, writes and client injection, plus a
timer-driven, polling-based **pseudo trigger**.

!!! warning "Experimental — not production-ready"
    This is pattern exploration. APIs and behavior may change; it is not
    recommended as a production dependency. Dialect availability is not proof
    of database or feature verification.

These decorators do **not** register native Azure Functions binding extensions.
The host sees your HTTP/timer trigger; the Python wrapper performs database I/O.
For Azure SQL / SQL Server, prefer
[Microsoft's official Azure SQL bindings](https://learn.microsoft.com/azure/azure-functions/functions-bindings-azure-sql)
when they fit. See the [comparison](28-vs-official-azure-sql-bindings.md).

## Features

- **DB Change Detection (Trigger)**: Poll-based pseudo trigger that detects new/changed rows via cursor tracking
- **Input Binding**: Read rows declaratively with `@db.input()` — data injected into your handler
- **Output Binding**: Write rows declaratively with `@db.output()` and `DbOut.set()`
- **Client Injection**: Full imperative control with `@db.inject_reader()` / `@db.inject_writer()`
- **Dialect-based access**: SQLite and optional PostgreSQL, MySQL and SQL Server
  drivers; [verification varies by database and operation](30-database-operation-support.md)
- **Functions v2 composition**: Python wrappers beneath native host triggers,
  not native DB bindings

## Quick Start

```bash
python -m pip install "azure-functions-db==0.9.1"
```

Start with the [complete SQLite quickstart](getting-started.md): prepare a local
table, write a row, read it back, and see the captured result. No cloud services
or Functions host required. It was run against published PyPI 0.9.1, not main.

## Choose a path

- **First run:** [SQLite quickstart](getting-started.md).
- **Functions app:** [input](examples/input_binding.md), [output](examples/output_binding.md)
  or [client injection](examples/client_injection.md).
- **Remote database:** [verification matrix](30-database-operation-support.md),
  [connection budget](25-engine-provider-pooling.md#connection-lifecycle) and
  [passwordless Azure SQL](examples/managed_identity_mssql.md).
- **Polling experiment:** [runtime and failure guarantees](24-polling-runtime-semantics.md).
  Require safe source ordering and idempotent handlers; never assume exactly-once.

## Documentation

- [Installation](installation.md) — install and verify the package
- [Getting Started](getting-started.md) — quickstart walkthrough
- [Examples](examples/input_binding.md) — complete code examples
- [API Reference](api.md) — auto-generated API docs
- [Troubleshooting](troubleshooting.md) — common issues and solutions
- [FAQ](faq.md) — frequently asked questions

## Docs ownership & canonical sources

User onboarding lives under **Getting Started**, **User Guide** and **Examples**.
Historical plans, ADRs and internal notes live under **Maintainers**; their
numbered URLs remain unchanged. No inbound page path is renamed by this layout.

This project maintains two complementary documentation sets:

- **Numbered specs & ADRs** (`00-*` … `28-*`, including the ADRs) are the **canonical source for design and API contract**. `04-python-api-spec.md` is the authoritative API reference; the auto-generated [API Reference](api.md) is derived from source and cross-links back to it.
- **Standard user-facing pages** (this index, [Installation](installation.md), [Getting Started](getting-started.md), [Troubleshooting](troubleshooting.md), [FAQ](faq.md)) are **derivations** tuned for task-oriented reading.

**When changing behavior, update `04-python-api-spec.md` first, then propagate to the user-facing pages** so the two systems do not drift.
