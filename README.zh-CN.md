# Azure Functions DB

> ⚠️ **实验性（Experimental）** — 处于模式探索阶段。API 和行为可能会变化，暂不建议作为生产依赖使用。

[![PyPI](https://img.shields.io/pypi/v/azure-functions-db.svg)](https://pypi.org/project/azure-functions-db/)
[![Downloads](https://static.pepy.tech/badge/azure-functions-db/month)](https://pepy.tech/project/azure-functions-db)
[![Python Version](https://img.shields.io/badge/python-3.11%20%7C%203.12%20%7C%203.13%20%7C%203.14-blue)](https://pypi.org/project/azure-functions-db/)
[![CI](https://github.com/yeongseon/azure-functions-db-python/actions/workflows/ci-test.yml/badge.svg)](https://github.com/yeongseon/azure-functions-db-python/actions/workflows/ci-test.yml)
[![Release](https://github.com/yeongseon/azure-functions-db-python/actions/workflows/publish.yml/badge.svg)](https://github.com/yeongseon/azure-functions-db-python/actions/workflows/publish.yml)
[![codecov](https://codecov.io/gh/yeongseon/azure-functions-db-python/branch/main/graph/badge.svg)](https://codecov.io/gh/yeongseon/azure-functions-db-python)
[![pre-commit](https://img.shields.io/badge/pre--commit-enabled-brightgreen?logo=pre-commit)](https://pre-commit.com/)
[![Docs](https://img.shields.io/badge/docs-yeongseon.dev-blue)](https://yeongseon.dev/azure-functions-python/db/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

Read this in: [English](README.md) | [한국어](README.ko.md) | [日本語](README.ja.md)

> ℹ️ 本翻译由社区维护，仅供参考，可能落后于最新的 [English README](README.md)。请以英文版为准。

面向 **Azure Functions Python v2** 的数据库集成库，提供基于轮询的变更检测触发器，以及基于 SQLAlchemy 的输入/输出绑定。

---

**Azure Functions Python DX Toolkit** 的一部分
→ 为 Azure Functions 带来类似 FastAPI 的开发体验

## 为什么需要它

Azure Functions Python v2 缺少内置的数据库集成方案：

- **没有通用 SQLAlchemy 触发器** — 与官方 Azure SQL 绑定不同的多 dialect 实验
- **Python 包装器方式** — 使用装饰器读写 DB，不是宿主扩展
- **驱动选择复杂** — 每种数据库都需要不同驱动、连接字符串和配置
- **缺少变更检测** — polling、CDC、outbox 模式每次都要从零搭建

## 它能做什么

- **伪 DB 触发器** — 基于轮询的变更检测，带 checkpoint、lease 和 at-least-once 语义
- **多数据库支持** — 通过 SQLAlchemy dialect 支持 PostgreSQL、MySQL、SQL Server
- **一次 `pip install`** — 单一包，通过 extras 选择数据库驱动
- **数据注入** — `input` 注入查询结果；`output` 通过显式 `.set()` 写入
- **客户端注入** — 需要命令式控制时可使用 `inject_reader`/`inject_writer`

## Shared Core

`azure-functions-db-python` 提供了面向后续绑定的共享基础设施。使用 `DbConfig` 统一连接配置；当多个组件需要复用惰性创建的 SQLAlchemy 引擎时，使用 `EngineProvider`。

## Installation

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

你的 Function App 依赖应包含：

```text
azure-functions
azure-functions-db[postgres]
```

## Quick Start

在 Python 3.11 环境运行 `python -m pip install "azure-functions-db==0.9.1"`。
将以下脚本保存为 `quickstart.py`，运行 `python quickstart.py`。
仅在临时目录中运行：脚本会重建本地 `quickstart.db` 的 `users` 表，无需云服务。
GitHub/main 与 PyPI 的版本可能不同。这不是原生 Azure Functions 绑定；
dialect 可连接不等于经过验证的数据库支持。Azure SQL/SQL Server 场景适合时，
优先使用 Microsoft 官方 SQL 绑定。项目仍为实验性，不建议作为生产依赖。

```python
import sqlite3

from azure_functions_db import DbBindings, DbOut

with sqlite3.connect("quickstart.db") as connection:
    connection.execute("DROP TABLE IF EXISTS users")
    connection.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)")

db = DbBindings()


@db.output("out", url="sqlite:///quickstart.db", table="users")
def create_user(out: DbOut) -> str:
    out.set({"id": 1, "name": "Ada"})
    return "Created"


@db.input("users", url="sqlite:///quickstart.db",
          query="SELECT id, name FROM users WHERE id = :id", params={"id": 1})
def list_users(users: list[dict]) -> list[dict]:
    return users


print(create_user())
print(list_users())
```

PyPI 0.9.1 / Python 3.11 下验证的实际输出：

```text
Created
[{'id': 1, 'name': 'Ada'}]
```

`out.set()` 会立即写入。以下旧示例可能滞后，请优先参考
[最新英文首次运行指南](https://yeongseon.dev/azure-functions-python/db/getting-started/)和
[数据库验证表](https://yeongseon.dev/azure-functions-python/db/30-database-operation-support/)。

后续步骤（英文原文）：[客户端注入](docs/examples/client_injection.md) ·
[轮询与交付限制](docs/24-polling-runtime-semantics.md) ·
[每个工作进程的连接预算](docs/25-engine-provider-pooling.md#connection-lifecycle) ·
[无密码连接的验证范围](docs/25-engine-provider-pooling.md#postgresql-entra-verification-boundary) ·
[当前 API](docs/api.md) · [故障排除](docs/troubleshooting.md) · [支持](SUPPORT.md)。
使用 `python -c 'from importlib.metadata import version; print(version("azure-functions-db"))'` 查看已安装版本。

### 该用哪个装饰器？

| Need | Decorator | Mode |
|------|-----------|------|
| Read data into handler | `input` | Declarative (data injection) |
| Write data to DB | `output` | Declarative (data injection) |
| Complex reads (multiple queries) | `inject_reader` | Imperative (client injection) |
| Complex writes (transactions) | `inject_writer` | Imperative (client injection) |
| React to DB changes | `trigger` | Event-driven (pseudo-trigger) |

### Input Binding (data injection)

`input` 会将实际查询结果直接注入处理函数，无需手动创建客户端。

**Row lookup mode** — 通过主键读取单行：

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

**Query mode** — 使用 SQL 获取多行：

```python
# Multiple rows by SQL query
@db.input("users", url="%DB_URL%",
             query="SELECT * FROM users WHERE active = :active",
             params={"active": True})
def list_active_users(users: list[dict]) -> None:
    for user in users:
        print(user["email"])
```

### Output Binding (data injection)

`output` 会向处理函数注入 `DbOut` 实例；调用 `.set()` 以显式写入。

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

处理函数的返回值与数据库写入相互独立，可用于 HTTP 响应或其他用途。

```python
import azure.functions as func
from azure_functions_db import DbBindings, DbOut

db = DbBindings()

@db.output("out", url="%DB_URL%", table="orders")
def create_order(req: func.HttpRequest, out: DbOut) -> func.HttpResponse:
    out.set({"id": 1, "status": "pending"})
    return func.HttpResponse("Created", status_code=201)
```

支持 upsert 的方言：PostgreSQL、SQLite、MySQL。

### Client Injection (imperative escape hatches)

对于复杂操作（多查询、事务、update/delete），可用 `inject_reader`/`inject_writer` 注入客户端实例。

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
    writer.delete(pk={"id": 1})
```

### Trigger (change detection)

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
        print(f"Order {event.pk}: {event.op}")
```

> 这是一个 **伪触发器** —— 需要配合真实的 Azure Functions 触发器（例如 timer）触发执行。

> 完整 API 参考见 [Python API Spec](docs/04-python-api-spec.md)。

### Combined: Trigger + Binding

处理数据库变更并将结果写入另一张表。使用 `EngineProvider` 共享连接池。

```python
import azure.functions as func
from azure.storage.blob import ContainerClient

import os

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

完整可运行示例见 [`examples/trigger_with_binding/`](examples/trigger_with_binding/)。

## 异步处理器

支持 `async def` 处理器。`azure-functions-db` 内部的 SQLAlchemy 操作以同步方式运行；当 `async` 处理器调用绑定（输入获取、`DbOut.set(...)`、轮询提交等）时，该包会通过 `asyncio.to_thread` 将阻塞调用卸载到工作线程，因此事件循环不会被阻塞。

该包内部**不**使用 SQLAlchemy `AsyncEngine`。如果需要完全原生的 asyncio 驱动（例如 `asyncpg`、`aiomysql`），请在绑定之外自行驱动它们。`azure-functions-db` 刻意只暴露单一的同步引擎路径，以保证各 dialect 的行为保持一致。

> **例外 —— `@db.trigger` 不支持异步处理器。** 由于 `PollTrigger.run()` 是同步的，`trigger` 装饰器会在装饰时抛出 `ConfigurationError` 以拒绝异步处理器；此外 `PollTrigger.run()` 作为防御性运行时保护，在被传入异步可调用对象时会抛出 `TypeError`。请为 `@db.trigger` 使用同步处理器。

### 异步 writer 事务

`@db.inject_writer` 注入到 `async def` 处理器中的异步 writer 代理提供 `insert`、`insert_many`、`upsert`、`upsert_many`、`update`、`delete`、`close`，以及用于多语句原子性的 `transaction()` 异步上下文管理器。

由于 SQLAlchemy 的 `Connection` / `Transaction` 对象在多线程间共享并不安全，而 `asyncio.to_thread` 又不会把任务固定到某个 OS 线程，因此 `transaction()` 会在 `async with` 块期间把**整个事务**固定到一个专用工作线程上。通过所产出代理发起的每次写入都会路由到该线程，所以底层连接始终只被单个线程触碰。事务在正常退出时提交，块内抛出异常时回滚：

```python
from azure_functions_db import DbBindings

db = DbBindings()


@db.inject_writer("writer", url="%DB_URL%", table="orders")
async def transfer(writer) -> None:
    async with writer.transaction() as tx:
        await tx.insert(data={"id": 1, "status": "pending"})
        await tx.update(data={"status": "shipped"}, pk={"id": 1})
```

注意事项：

- 块内的并发写入（例如通过 `asyncio.gather`）会在被固定的线程上**串行化**；SQLAlchemy 连接即便在同一线程上也不能并发使用。
- 提交失败会表现为 `WriteError`；回滚期间的失败会被记录日志，并保留原始异常。
- 如果你更想全程使用同步的 `DbWriter`，也可以用一次 `asyncio.to_thread` 调用包住整个工作单元，由它端到端驱动 `DbWriter.transaction()`。

## Supported Databases

| Database | Extra | Driver |
|----------|-------|--------|
| PostgreSQL | `azure-functions-db[postgres]` | [psycopg](https://www.psycopg.org/) |
| MySQL | `azure-functions-db[mysql]` | [PyMySQL](https://pymysql.readthedocs.io/) |
| SQL Server | `azure-functions-db[mssql]` | [pyodbc](https://github.com/mkleehammer/pyodbc) |

## Scope

- Azure Functions Python **v2 programming model**
- Timer-triggered functions for poll-based change detection
- SQLAlchemy 2.0+ for database abstraction
- Checkpoint storage via Azure Blob Storage
- Read/write bindings via HTTP/Queue/Event triggers

该包**不会**实现原生 Azure Functions 触发器扩展。它是在现有 timer trigger 之上实现的轮询方案。

## Observability

`azure-functions-db-python` 提供结构化日志辅助能力以及轻量级 `MetricsCollector` 协议，可接入你自己的指标后端而无需引入重依赖。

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

- **Pseudo trigger** — 用基于 timer 的 polling 替代原生 C# 扩展（[ADR-001](docs/16-ADR-001-pseudo-trigger-over-native.md)）
- **SQLAlchemy-centric** — 用单一 ORM 层支持所有数据库（[ADR-002](docs/17-ADR-002-sqlalchemy-centric-adapter.md)）
- **Blob checkpoint** — 使用 Azure Blob Storage 持久化 checkpoint（[ADR-003](docs/18-ADR-003-blob-checkpoint-mvp.md)）
- **At-least-once** — 默认交付语义，支持幂等处理（[ADR-004](docs/19-ADR-004-at-least-once-default.md)）
- **Unified package** — 将 trigger + binding 放在同一包中（[ADR-005](docs/23-ADR-005-unified-package-design.md)）
- **Python 包装层而非原生扩展** — 在 timer trigger 之上使用 Python 装饰器，而不是 .NET 的 Azure Functions 扩展（[ADR-006](docs/27-ADR-006-no-native-extension.md)）
- **借助固定工作线程的异步事务** — 不引入原生 async 驱动，由 `async with writer.transaction()` 把事务固定到单个工作线程（[ADR-007](docs/29-ADR-007-async-writer-transaction.md)）

## Duplicate Handling

该包提供 **at-least-once** 交付。进程崩溃、lease 切换或提交失败时可能出现重复。处理函数必须具备幂等性。详见 [Semantics — Duplicate Windows](docs/03-semantics.md#13-duplicate-and-reprocessing-windows)。

## Documentation

- Full docs: [yeongseon.dev/azure-functions-python/db](https://yeongseon.dev/azure-functions-python/db/)
- Examples: `examples/`
- [Architecture](docs/02-architecture.md)
- [Semantics](docs/03-semantics.md)
- [Python API Spec](docs/04-python-api-spec.md)
- [Adapter SDK](docs/05-adapter-sdk.md)

## Ecosystem

这是 **Azure Functions Python DX Toolkit** 的一部分：

| Package | Role |
|---------|------|
| [azure-functions-openapi-python](https://github.com/yeongseon/azure-functions-openapi-python) | OpenAPI spec generation and Swagger UI |
| [azure-functions-validation-python](https://github.com/yeongseon/azure-functions-validation-python) | Request/response validation and serialization |
| **azure-functions-db-python** | SQLAlchemy-powered DB integration helpers (poll-based pseudo trigger, input/output/client injection) |
| [azure-functions-langgraph-python](https://github.com/yeongseon/azure-functions-langgraph-python) | LangGraph deployment adapter for Azure Functions |
| [azure-functions-scaffold-python](https://github.com/yeongseon/azure-functions-scaffold-python) | Project scaffolding CLI |
| [azure-functions-logging-python](https://github.com/yeongseon/azure-functions-logging-python) | Structured logging and observability |
| [azure-functions-doctor-python](https://github.com/yeongseon/azure-functions-doctor-python) | Pre-deploy diagnostic CLI |
| [azure-functions-cookbook-python](https://github.com/yeongseon/azure-functions-cookbook-python) | Recipes and examples |

## Disclaimer

本项目是独立的社区项目，与 Microsoft 没有关联，也未获得 Microsoft 的认可或维护。

Azure 和 Azure Functions 是 Microsoft Corporation 的商标。

## License

MIT
