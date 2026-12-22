# DESIGN.md

Design Principles for `azure-functions-db-python`

**Experimental, not production-ready.** Dialect reach, local tests, CI-backed
operations and Azure-deployed features are separate evidence levels; see the
[verification matrix](docs/30-database-operation-support.md). User-facing
[architecture](docs/02-architecture.md), [connection lifecycle](docs/25-engine-provider-pooling.md#connection-lifecycle)
and [polling failure design](docs/24-polling-runtime-semantics.md#polling-state-and-failure-design)
describe the implemented boundaries, not a future native extension.

## Purpose

This document defines the architectural boundaries and design principles of the project.

## Design Goals

- Provide poll-based change detection for SQL databases in Azure Functions Python v2.
- Offer decorator-based input/output bindings with predictable handler behavior.
- Normalize multi-database support through SQLAlchemy and focused driver extras.
- Keep trigger, binding, and shared engine lifecycle utilities cohesive but modular.

## Non-Goals

This project does not aim to:

- Replace Azure Functions scheduling, routing, or hosting behavior
- Implement a native C# database trigger extension for Azure Functions
- Hide SQL semantics behind a custom ORM or query language
- Own application-level retry orchestration, deployment, or infrastructure lifecycle

## Design Principles

- Poll-based trigger semantics must be explicit, observable, and at-least-once by default.
- Decorators should inject data or clients without changing core function semantics.
- Shared connection infrastructure (`DbConfig`, `EngineProvider`) should be reusable across bindings.
- Multi-database behavior should stay dialect-aware while preserving a single public API shape.
- Example applications should demonstrate explicit experimental boundaries and
  verified behavior, not imply production readiness.

## Architecture

### Core Mechanism: Timer-Driven Polling + Decorator-Based Bindings

The architecture separates event detection (timer-triggered polling) from data access injection (input/output/client decorators). `SqlAlchemySource` tracks cursor-ordered changes from relational tables, `BlobCheckpointStore` persists progress and lease state, and `DbBindings` adapters inject rows, writers, or change batches into handlers. `EngineProvider` centralizes lazy SQLAlchemy engine reuse when trigger and bindings share database infrastructure.

```mermaid
flowchart TD
    TIMER["Azure Functions Timer Trigger"] --> TRIG["@db.trigger(...)"]
    TRIG --> RUNNER["PollTrigger / PollRunner"]
    RUNNER --> SRC["SqlAlchemySource\n(cursor + PK scan)"]
    RUNNER --> LEASE["BlobCheckpointStore\n(checkpoint + lease)"]
    SRC --> EVENTS["list[RowChange]"]
    EVENTS --> HANDLER["Function Handler"]

    subgraph Bindings ["Decorator-Based Bindings"]
        IN["@db.input(...)"] --> HANDLER
        OUT["@db.output(...)"] --> HANDLER
        READER["@db.inject_reader(...)"] --> HANDLER
        WRITER["@db.inject_writer(...)"] --> HANDLER
    end

    ENGINE["EngineProvider\n(shared SQLAlchemy engines)"] --> SRC
    ENGINE --> IN
    ENGINE --> OUT
    ENGINE --> READER
    ENGINE --> WRITER
```

Note: `@db.trigger(...)` is a pseudo-trigger and must be composed with a real Azure Functions trigger (typically `@app.schedule(...)`).

## Integration Boundaries

- OpenAPI document generation belongs to `azure-functions-openapi-python`.
- Runtime request/response validation belongs to `azure-functions-validation-python`.
- This repository owns poll-based DB trigger orchestration, DB input/output bindings, and shared SQLAlchemy engine/config primitives.

## Compatibility Policy

- Minimum supported Python version: `3.11`
- Supported runtime target: Azure Functions Python v2 programming model
- Public APIs follow semantic versioning expectations

## Change Discipline

### Documentation diagrams

- Primary action: follow the documented lifecycle; no new call to action.
- Information priorities: experimental boundary, lifecycle order, ownership details.
- Required content: existing participant/message labels and inbound heading anchors.
- Left out on purpose: zoom controls and a second mobile-only diagram to maintain.
- Palette: use Mermaid's built-in `default` / `dark` themes with Material's
  `default` / `slate` palettes, including sequence signals, actors and notes.
- Layout: documentation sequences - preserve readable labels in wide diagrams ->
  horizontal reel; scroll owner: `.mermaid` (horizontal), document (vertical);
  anti-patterns: shrinking nine participants into a phone width or widening the page.
- Reused primitive: Mermaid SVG in a locally scrolling region; sequence regions
  have a keyboard focus stop and accessible name, retaining the browser focus ring.

- Trigger delivery semantics changes require explicit regression coverage and docs updates.
- Checkpoint/lease behavior changes are user-facing reliability changes and must be called out.
- New database dialect behavior must include tests and examples demonstrating expected parity.

## Sources

- [Azure Functions Python developer reference](https://learn.microsoft.com/en-us/azure/azure-functions/functions-reference-python)
- [Azure Functions timer trigger](https://learn.microsoft.com/en-us/azure/azure-functions/functions-bindings-timer)
- [SQLAlchemy Documentation](https://docs.sqlalchemy.org/)

## See Also

- [azure-functions-openapi-python — Architecture](https://github.com/yeongseon/azure-functions-openapi-python) - OpenAPI spec generation and Swagger UI
- [azure-functions-validation-python — Architecture](https://github.com/yeongseon/azure-functions-validation-python) - Request/response validation pipeline
- [azure-functions-logging-python — Architecture](https://github.com/yeongseon/azure-functions-logging-python) - Structured logging with contextvars
- [azure-functions-doctor-python — Architecture](https://github.com/yeongseon/azure-functions-doctor-python) - Pre-deploy diagnostic CLI
- [azure-functions-scaffold-python — Architecture](https://github.com/yeongseon/azure-functions-scaffold-python) - Project scaffolding CLI
