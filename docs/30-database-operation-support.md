# Database operation verification matrix

!!! warning "Experimental — no blanket database certification"
    A driver extra or SQLAlchemy dialect only supplies a connection path.
    Test-backed operations, CI execution and Azure execution are separate levels.
    None makes this package production-ready.

## Environment evidence levels

Checked on 2026-12-07. The latest inspected
[DB integration run](https://github.com/yeongseon/azure-functions-db-python/actions/runs/47093379776)
at `c09efa61a40b7743eff624f57d790d6a3423af2b` had successful SQLite,
PostgreSQL, MySQL and SQL Server jobs. This is evidence for **that revision**,
not a claim that the current head or published 0.9.1 passed the same lanes.

| Database | Dialect-connectable | Local verified | CI verified | Azure verified |
| --- | --- | --- | --- | --- |
| SQLite | Built-in Python driver | Published 0.9.1 input/output quickstart (2026-12-08); real source tests | Successful selected integration job at cited SHA | Not verified as a shared Azure database |
| PostgreSQL | `postgres` extra | Not executed in this documentation task | Successful selected integration job at cited SHA | A PostgreSQL HTTP smoke lane exists; latest inspected run failed, so no fresh Azure verification claim |
| MySQL | `mysql` extra | Not executed here | Successful selected integration job at cited SHA | No database-specific Azure lane found |
| SQL Server | `mssql` extra plus OS ODBC driver | Not executed here | Successful selected integration job at cited SHA | No SQL Server Azure lane found |
| Oracle / CockroachDB / DuckDB / other dialects | Bring driver/dialect; connection is conditional on SQLAlchemy compatibility | Unverified here | No selected backend lane found | Unverified here |

**Feature verified** means a named operation has executed, not that every feature
works. **Unverified** means no execution evidence is supplied for that combination;
it is not a claim that it cannot work. The current [quickstart](getting-started.md)
only verifies SQLite input/output Python wrappers against the installed wheel.

Evidence sources:

- `.github/workflows/db-integration.yml`: SQLite, PostgreSQL 16, MySQL 8 and SQL
  Server 2022 selected integration lanes; configured skips fail closed.
- `tests/integration/db/test_reader_live.py`, `test_writer_live.py` and
  `test_source_live.py`: reads, writes and source polling. Writer upsert fixtures
  select only SQLite, PostgreSQL and MySQL; SQL Server upsert is unsupported.
- `.github/workflows/e2e-azure.yml` deploys a PostgreSQL-backed Functions app.
  `tests/e2e/azure/test_azure_smoke.py` checks HTTP input/output and client
  injection, **not timer polling**, all dialects or every operation.
- Latest inspected [standalone Azure run](https://github.com/yeongseon/azure-functions-db-python/actions/runs/46489519638)
  at `1e8a828b0d5a159cd9aaacfb1f01e9a10c7cb971` failed. No Azure resources or
  service calls were used for this documentation task.
- Blob checkpoint verification in `tests/integration/test_checkpoint_store_live.py`
  uses Azurite in CI; it is separate from database-dialect certification.

## Historical operation evidence

“Verified” below means the listed test actually executed on the named backend;
an executable test alone is not proof of execution. “Implemented” means runtime
code exists but the combination has not been executed in the cited evidence.
SQLAlchemy dialect availability alone is not certification.

Verification date: 2026-10-16. Local evidence used Python 3.11.16,
SQLAlchemy 2.0.50, package source `0fb2224`, and SQLite. PostgreSQL, MySQL, and
SQL Server require their selected CI service lanes; they were not available in
this local environment.

| Operation / contract | SQLite | PostgreSQL | MySQL | SQL Server |
| --- | --- | --- | --- | --- |
| Read / reflected table | Verified | Implemented; live lane | Implemented; live lane | Implemented; live lane |
| Integer cursor + PK resume | Verified | Implemented; live lane | Implemented; live lane | Implemented; live lane |
| DateTime cursor + equal-time PK tie-break | Verified | Unverified locally | Unverified locally | Unverified locally |
| Insert / batch insert | Verified | Implemented; live lane | Implemented; live lane | Implemented; live lane |
| Update / delete / transaction | Verified | Implemented; live lane | Implemented; live lane | Implemented; live lane |
| Upsert / batch upsert | Verified | Implemented; live lane | Implemented; live lane | Explicitly unsupported |

## Persisted typed cursor evidence

[`test_persisted_datetime_cursor_resumes_fresh_source`](https://github.com/yeongseon/azure-functions-db-python/blob/main/tests/integration/db/test_source_live.py)
uses the existing backend fixtures/markers. It executes five ticks over four
rows, writes each complete checkpoint as JSON to disk, reloads it into a fresh
store, source and runner, and verifies exact composite primary keys and every
resume position across equal timestamps. Both reflected-table mode and raw
query mode (`cursor_types=[datetime, int, int]`) are covered. Raw query results
are not promised to be typed rows; `cursor_types` governs checkpoint binding.

Local Python 3.11 execution: `1010 passed, 87 skipped, 11 deselected, 23 warnings
in 42.00s`. SQLite's two new cases passed; remote backends were skipped because
their settings were absent. Required CI runs the same marked cases on actual
PostgreSQL, MySQL and SQL Server; see the issue-linked PR's final CI evidence.

This is also the representative **composite cursor** persistence round trip.
Decimal and UUID have focused codec tests in
[`test_adapter_sqlalchemy.py`](https://github.com/yeongseon/azure-functions-db-python/blob/main/tests/test_adapter_sqlalchemy.py); no live
persisted Decimal/UUID cross-backend claim is made. The supported upsert
dialects remain PostgreSQL, SQLite and MySQL; SQL Server upsert is unsupported.

Selected-backend CI must fail closed when its configured backend collects no
tests or skips every selected case. Ordinary local runs intentionally skip
servers whose `TEST_*_URL` variable is absent.
