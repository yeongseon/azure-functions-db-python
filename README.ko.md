# Azure Functions DB

> ⚠️ **실험적(Experimental)** — 패턴 탐색 단계입니다. API와 동작이 변경될 수 있으며, 아직 프로덕션 의존성으로 권장되지 않습니다.

[![PyPI](https://img.shields.io/pypi/v/azure-functions-db.svg)](https://pypi.org/project/azure-functions-db/)
[![Downloads](https://static.pepy.tech/badge/azure-functions-db/month)](https://pepy.tech/project/azure-functions-db)
[![Python Version](https://img.shields.io/badge/python-3.11%20%7C%203.12%20%7C%203.13%20%7C%203.14-blue)](https://pypi.org/project/azure-functions-db/)
[![CI](https://github.com/yeongseon/azure-functions-db-python/actions/workflows/ci-test.yml/badge.svg)](https://github.com/yeongseon/azure-functions-db-python/actions/workflows/ci-test.yml)
[![Release](https://github.com/yeongseon/azure-functions-db-python/actions/workflows/publish.yml/badge.svg)](https://github.com/yeongseon/azure-functions-db-python/actions/workflows/publish.yml)
[![codecov](https://codecov.io/gh/yeongseon/azure-functions-db-python/branch/main/graph/badge.svg)](https://codecov.io/gh/yeongseon/azure-functions-db-python)
[![pre-commit](https://img.shields.io/badge/pre--commit-enabled-brightgreen?logo=pre-commit)](https://pre-commit.com/)
[![Docs](https://img.shields.io/badge/docs-yeongseon.dev-blue)](https://yeongseon.dev/azure-functions-python/db/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

Read this in: [English](README.md) | [日本語](README.ja.md) | [简体中文](README.zh-CN.md)

> ℹ️ 이 번역은 커뮤니티가 관리하는 참고용 문서로, 최신 [English README](README.md)보다 뒤처질 수 있습니다. 정확한 최신 정보는 영어 원문을 기준으로 하세요.

**Azure Functions Python v2**를 위한 데이터베이스 통합 라이브러리로, SQLAlchemy 기반의 폴링 변경 감지 트리거와 입력/출력 바인딩을 제공합니다.

---

**Azure Functions Python DX Toolkit**의 일부
→ Azure Functions에 FastAPI와 유사한 개발자 경험 제공

## 이 프로젝트가 필요한 이유

Azure Functions Python v2에는 데이터베이스 통합에 대한 기본 스토리가 없습니다.

- **범용 SQLAlchemy 트리거 부재** — 공식 Azure SQL 바인딩과는 다른 다중 dialect 실험
- **Python 래퍼 방식** — 호스트 확장 대신 데코레이터로 DB 읽기/쓰기 통합
- **드라이버 혼란** — 데이터베이스마다 드라이버, 연결 문자열, 설정이 모두 다름
- **변경 감지 부재** — polling, CDC, outbox 패턴을 매번 처음부터 구현해야 함

## 제공 기능

- **의사 DB 트리거** — 체크포인트, 리스, at-least-once 전달을 포함한 폴링 기반 변경 감지
- **멀티 DB 지원** — SQLAlchemy dialect를 통한 PostgreSQL, MySQL, SQL Server 지원
- **단일 `pip install`** — 데이터베이스별 선택 extras를 갖춘 단일 패키지
- **데이터 주입** — `input`은 쿼리 결과를 주입하고 `output`은 명시적 `.set()` 쓰기 제공
- **클라이언트 주입** — 필요 시 `inject_reader`/`inject_writer`로 명령형 제어 가능

## Shared Core

`azure-functions-db-python`는 향후 바인딩에서 재사용할 공통 인프라를 제공합니다. 정규화된 연결 설정에는 `DbConfig`를, 여러 컴포넌트에서 지연 생성 SQLAlchemy 엔진을 공유할 때는 `EngineProvider`를 사용하세요.

## 설치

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

Function App 의존성에는 다음이 포함되어야 합니다.

```text
azure-functions
azure-functions-db[postgres]
```

## 빠른 시작

Python 3.11 환경에서 `python -m pip install "azure-functions-db==0.9.1"`로
게시된 패키지를 설치하세요. 아래를 `quickstart.py`로 저장하고
`python quickstart.py`로 실행합니다. 임시 디렉터리에서만 실행하세요:
로컬 `quickstart.db`의 `users` 테이블을 다시 만듭니다. 클라우드는 필요 없습니다.
GitHub/main과 PyPI 버전은 다를 수 있습니다. 이 패키지는 네이티브 Azure
Functions 바인딩이 아니며, dialect 연결 가능 여부는 검증된 지원을 뜻하지 않습니다.
Azure SQL/SQL Server 시나리오에 맞으면 Microsoft 공식 SQL 바인딩을 우선하세요.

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

PyPI 0.9.1 / Python 3.11에서 확인한 실제 출력:

```text
Created
[{'id': 1, 'name': 'Ada'}]
```

`out.set()`이 즉시 쓰기를 수행합니다. 아래 기존 예제보다
[최신 영어 첫 실행 가이드](https://yeongseon.dev/azure-functions-python/db/getting-started/)와
[DB 검증 표](https://yeongseon.dev/azure-functions-python/db/30-database-operation-support/)를 우선하세요.

다음 단계 (영어 원문): [클라이언트 주입](docs/examples/client_injection.md) ·
[폴링과 전달 한계](docs/24-polling-runtime-semantics.md) ·
[워커별 연결 예산](docs/25-engine-provider-pooling.md#connection-lifecycle) ·
[암호 없는 연결의 검증 범위](docs/25-engine-provider-pooling.md#postgresql-entra-verification-boundary) ·
[현재 API](docs/api.md) · [문제 해결](docs/troubleshooting.md) · [지원](SUPPORT.md).
설치한 버전은 `python -c 'from importlib.metadata import version; print(version("azure-functions-db"))'`으로 확인하세요.

### 어떤 데코레이터를 써야 하나요?

| Need | Decorator | Mode |
|------|-----------|------|
| Read data into handler | `input` | Declarative (data injection) |
| Write data to DB | `output` | Declarative (data injection) |
| Complex reads (multiple queries) | `inject_reader` | Imperative (client injection) |
| Complex writes (transactions) | `inject_writer` | Imperative (client injection) |
| React to DB changes | `trigger` | Event-driven (pseudo-trigger) |

### Input Binding (data injection)

`input`은 실제 쿼리 결과를 핸들러에 직접 주입합니다. 별도 클라이언트가 필요하지 않습니다.

**Row lookup mode** — 기본 키로 단일 행 조회:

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

**Query mode** — SQL로 다중 행 조회:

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

`output`은 `DbOut` 인스턴스를 핸들러에 주입합니다. 명시적으로 쓰려면 `.set()`을 호출하세요.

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

핸들러의 반환값은 DB 쓰기와 독립적입니다. HTTP 응답 등 원하는 용도로 사용하세요.

```python
import azure.functions as func
from azure_functions_db import DbBindings, DbOut

db = DbBindings()

@db.output("out", url="%DB_URL%", table="orders")
def create_order(req: func.HttpRequest, out: DbOut) -> func.HttpResponse:
    out.set({"id": 1, "status": "pending"})
    return func.HttpResponse("Created", status_code=201)
```

지원되는 upsert dialect: PostgreSQL, SQLite, MySQL.

### Client Injection (imperative escape hatches)

복잡한 작업(다중 쿼리, 트랜잭션, update/delete)에는 `inject_reader`/`inject_writer`로 클라이언트 인스턴스를 주입받아 사용하세요.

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

> 이것은 **의사 트리거**입니다. 실행을 위해서는 실제 Azure Functions 트리거(예: timer)가 필요합니다.

> 전체 API는 [Python API Spec](docs/04-python-api-spec.md)을 참고하세요.

### Combined: Trigger + Binding

데이터베이스 변경을 처리하고 다른 테이블에 결과를 기록합니다. 공유 연결 풀링을 위해 `EngineProvider`를 사용합니다.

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

전체 실행 예제는 [`examples/trigger_with_binding/`](examples/trigger_with_binding/)를 참고하세요.

## 비동기 핸들러

입력, 출력 및 클라이언트 주입은 `async def` 핸들러를 지원합니다. 읽기와 쓰기는 동기 SQLAlchemy 작업을 `asyncio.to_thread`로 오프로드하며, 비동기 출력/클라이언트 메서드는 `await`해야 합니다(예: `await out.set(...)`). 동기 클라이언트를 직접 호출하면 자동으로 오프로드되지 않습니다. 폴링은 동기 방식이며 이 비동기 경로에 포함되지 않습니다.

이 패키지는 내부적으로 SQLAlchemy `AsyncEngine`을 사용하지 **않습니다**. 완전한 네이티브 asyncio 드라이버(예: `asyncpg`, `aiomysql`)가 필요하다면 바인딩 외부에서 직접 다루세요. `azure-functions-db`는 모든 dialect에서 동작이 동일하게 유지되도록 의도적으로 단일 동기 엔진 경로만 노출합니다.

> **예외 — `@db.trigger`는 비동기 핸들러를 지원하지 않습니다.** `PollTrigger.run()`이 동기 방식으로 동작하기 때문에, `trigger` 데코레이터는 데코레이션 시점에 `ConfigurationError`를 발생시켜 비동기 핸들러를 거부합니다. 또한 `PollTrigger.run()`은 방어적 런타임 가드로서 비동기 콜러블이 전달되면 `TypeError`를 발생시킵니다. `@db.trigger`에는 동기 핸들러를 사용하세요.

### 비동기 writer 트랜잭션

`async def` 핸들러에 `@db.inject_writer`가 주입하는 비동기 writer 프록시는 `insert`, `insert_many`, `upsert`, `upsert_many`, `update`, `delete`, `close`와 함께, 여러 구문을 원자적으로 묶는 `transaction()` 비동기 컨텍스트 매니저를 제공합니다.

SQLAlchemy `Connection` / `Transaction` 객체는 스레드 간 공유가 안전하지 않고 `asyncio.to_thread`는 작업을 특정 OS 스레드에 고정해 주지 않습니다. 그래서 `transaction()`은 `async with` 블록이 유지되는 동안 **트랜잭션 전체**를 전용 워커 스레드 하나에 고정합니다. 블록이 넘겨주는 프록시로 수행된 모든 쓰기는 그 스레드로 라우팅되므로, 기저 커넥션은 항상 단일 스레드에서만 사용됩니다. 트랜잭션은 정상 종료 시 커밋되고, 블록에서 예외가 발생하면 롤백됩니다.

```python
from azure_functions_db import DbBindings

db = DbBindings()


@db.inject_writer("writer", url="%DB_URL%", table="orders")
async def transfer(writer) -> None:
    async with writer.transaction() as tx:
        await tx.insert(data={"id": 1, "status": "pending"})
        await tx.update(data={"status": "shipped"}, pk={"id": 1})
```

참고 사항:

- 블록 안에서 동시에 수행한 쓰기(예: `asyncio.gather`)는 고정된 스레드에서 **직렬화**됩니다. SQLAlchemy 커넥션은 한 스레드 안에서도 동시에 사용할 수 없습니다.
- 커밋 실패는 `WriteError`로 전달되며, 롤백 중 발생한 실패는 로그로 남기고 원래 예외를 보존합니다.
- 전부 동기 `DbWriter`로 유지하고 싶다면, `DbWriter.transaction()`을 끝까지 구동하는 하나의 `asyncio.to_thread` 호출로 작업 단위 전체를 감싸도 됩니다.

## 지원 데이터베이스

| Database | Extra | Driver |
|----------|-------|--------|
| PostgreSQL | `azure-functions-db[postgres]` | [psycopg](https://www.psycopg.org/) |
| MySQL | `azure-functions-db[mysql]` | [PyMySQL](https://pymysql.readthedocs.io/) |
| SQL Server | `azure-functions-db[mssql]` | [pyodbc](https://github.com/mkleehammer/pyodbc) |

## 범위

- Azure Functions Python **v2 programming model**
- Timer-triggered functions for poll-based change detection
- SQLAlchemy 2.0+ for database abstraction
- Checkpoint storage via Azure Blob Storage
- Read/write bindings via HTTP/Queue/Event triggers

이 패키지는 네이티브 Azure Functions 트리거 확장을 구현하지 않습니다. 기존 timer trigger 위에서 동작하는 폴링 기반 접근을 사용합니다.

## 관측 가능성

`azure-functions-db-python`는 구조화 로그 헬퍼와 가벼운 `MetricsCollector` 프로토콜을 제공하여, 하드 의존성 추가 없이 원하는 메트릭 백엔드를 연결할 수 있습니다.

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

## 주요 설계 결정

- **Pseudo trigger** — native C# extension 대신 timer 기반 polling ([ADR-001](docs/16-ADR-001-pseudo-trigger-over-native.md))
- **SQLAlchemy-centric** — 모든 데이터베이스를 위한 단일 ORM 계층 ([ADR-002](docs/17-ADR-002-sqlalchemy-centric-adapter.md))
- **Blob checkpoint** — 체크포인트 영속화를 위한 Azure Blob Storage ([ADR-003](docs/18-ADR-003-blob-checkpoint-mvp.md))
- **At-least-once** — 멱등성 지원을 전제로 한 기본 전달 보장 ([ADR-004](docs/19-ADR-004-at-least-once-default.md))
- **Unified package** — trigger + binding을 하나의 패키지로 제공 ([ADR-005](docs/23-ADR-005-unified-package-design.md))
- **네이티브 확장이 아닌 Python 래퍼** — .NET Azure Functions 확장 대신 timer trigger 위의 Python 데코레이터 ([ADR-006](docs/27-ADR-006-no-native-extension.md))
- **고정 워커 스레드 기반 비동기 트랜잭션** — 네이티브 async 드라이버를 추가하는 대신 `async with writer.transaction()`이 트랜잭션을 워커 스레드 하나에 고정 ([ADR-007](docs/29-ADR-007-async-writer-transaction.md))

## 중복 처리

이 패키지는 **at-least-once** 전달을 제공합니다. 프로세스 크래시, 리스 전환, 커밋 실패 시 중복이 발생할 수 있습니다. 핸들러는 멱등하게 작성되어야 합니다. 자세한 내용은 [Semantics — Duplicate Windows](docs/03-semantics.md#13-duplicate-and-reprocessing-windows)를 참고하세요.

## 문서

- 전체 문서: [yeongseon.dev/azure-functions-python/db](https://yeongseon.dev/azure-functions-python/db/)
- 예제: `examples/`
- [Architecture](docs/02-architecture.md)
- [Semantics](docs/03-semantics.md)
- [Python API Spec](docs/04-python-api-spec.md)
- [Adapter SDK](docs/05-adapter-sdk.md)

## 에코시스템

**Azure Functions Python DX Toolkit**의 일부:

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

## 면책 조항

이 프로젝트는 독립적인 커뮤니티 프로젝트이며 Microsoft와 제휴, 보증 또는 유지보수 관계가 없습니다.

Azure 및 Azure Functions는 Microsoft Corporation의 상표입니다.

## License

MIT
