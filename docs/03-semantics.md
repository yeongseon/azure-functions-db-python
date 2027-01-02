# Semantics

This document defines the **most important contracts** of the project.

> **Operating the polling trigger?** See
> [Polling Runtime & Failure Scenarios](24-polling-runtime-semantics.md) for
> the consolidated operational reference (tick lifecycle, duplicate windows,
> lease tuning, recovery procedures).

## 1. Core Guarantees

### 1.1 Delivery Contract (Precise Definition)
The default guarantee level is **at-least-once**.

Precise definition:
> Any eligible change visible to the deterministic adapter query after
> checkpoint `C` is retried until a handler attempt and its checkpoint commit
> succeed, while the poller continues making progress and retains source access.
> Once the checkpoint commit succeeds, the framework will not intentionally re-read rows at or below that checkpoint.
> This guarantee is only valid when the source preconditions below are satisfied.

### 1.2 Source Preconditions

See [late commits and safe polling cursors](34-late-commits-and-cursors.md) for
the reversed-commit simulation, decision rule, and outbox/CDC prerequisites.
Conditions the source must satisfy for the framework to operate correctly:
- The cursor column must be **monotonically non-decreasing**
- Commit visibility must follow cursor order: after checkpoint `(C, PK)` is
  committed, no transaction may become visible with a cursor lower than `C`
- Rows whose cursor value is `NULL` are not eligible for polling and are
  skipped; the framework never creates a checkpoint containing a `None` cursor
- The PK/tiebreaker must be **stable and support total ordering**
- The source query must be **deterministic**
- If cursor precision is too low, intermediate updates may be collapsed into one

### 1.3 Acknowledgment Boundary
- **Handler success ≠ acknowledgment**. Even if the handler succeeds, if the checkpoint commit fails, the batch remains unacknowledged.
- **Checkpoint commit success = acknowledgment**. Only at this point is the batch finalized.
- If the commit response is ambiguous (timeout), the next tick resolves this by reloading state.

### 1.4 Not Exactly-Once
The following are not guaranteed:

- Global exactly-once
- Complete cross-instance deduplication
- Cross-DB transactional exactly-once

### 1.5 Ordering
Default ordering is only attempted within the following scope:

- Within the same poller
- Within the same source query
- `ORDER BY cursor ASC, pk ASC`

Global ordering is not guaranteed.

## 2. Checkpoint Semantics

A checkpoint represents the "last event **successfully processed** up to this point."

The default JSON object is:

```text
{"cursor": [cursor_value, *tiebreaker_pk_values], "batch_id": batch_id}
```

### Important
The checkpoint advances **after handler success**, not immediately after fetch.

## 3. Duplicate Tolerance Policy

Duplicates may occur in the following situations:

- Process exits between handler success and checkpoint commit
- Another instance reprocesses after lease expiry
- Timer overlap
- Re-reads due to DB isolation characteristics
- Redeployment/restart

Therefore, user handlers must be idempotent by default.

Recommended patterns:
- event_id-based deduplication
- Target-side upsert
- Processed table tracking
- Downstream idempotency key usage

If the source cannot guarantee commit visibility in cursor order, use an outbox
or CDC. A custom overlapping look-back query is possible, but it intentionally
creates duplicates and requires durable deduplication by primary key/version.

## 4. Delete Semantics

In the cursor polling strategy, hard deletes are not detected by default.

Supported approaches:
- Soft delete column (`deleted_at`, `is_deleted`)
- Outbox row recording
- Native CDC strategy
- Tombstone table

If documentation or code claims delete support, it must be **specified per strategy**.

## 5. Cursor Semantics

### Supported Cursor Types
- Monotonic integer/bigint
- timestamp/datetime
- Logical version column
- Composite cursor

### Recommended Cursors
- `updated_at` + stable PK
- `version` + stable PK

### Not Recommended
- Strings with unstable sort order
- Naive datetime with unclear timezone
- Single `created_at` value that is never updated

## 6. Timestamp Tie Handling

Multiple rows sharing the same timestamp may be split across batch boundaries.
Therefore, the checkpoint uses **timestamp + PK tiebreaker** rather than a single timestamp.

Sort rules:
1. cursor ASC
2. PK ASC (tuple ASC for composite PKs)

## 7. Batch Semantics

A batch is the set of events delivered to the handler in a single invocation.

Default policy:
- Fixed upper limit on batch size
- Checkpoint advances when the entire batch succeeds
- If any row in the batch fails, the entire batch is reprocessed

### Future Options
- Row-by-row commit
- Partial batch acknowledgment
- Quarantine split

Not included in MVP.

## 8. Retry Semantics

Functions runtime retry and library-internal retry must not be confused.

Principles:
- DB fetch / retriable infrastructure errors: library-internal bounded retry is allowed
- Handler business errors: **opt-in** in-tick retry via `RetryPolicy` (default: no retry, error is surfaced as function failure so Functions runtime / operators can react)
- Checkpoint commit error: if commit fails, the batch remains unconfirmed

### 8.1 Handler Retry (Opt-in)

Callers may configure per-handler retry by passing a `RetryPolicy` to
`PollTrigger`. When configured, `PollRunner.tick()` invokes the handler up to
`max_retries + 1` times, sleeping `RetryPolicy.delay_for_attempt(attempt)`
between attempts (exponential backoff, capped by `max_delay_seconds`).

Semantics:
- No `retry_policy` (default): the handler is invoked exactly once per tick. Any exception propagates and the batch is reprocessed on the next tick.
- With `retry_policy`: retries occur **inside the current tick** while the poller holds its lease. Only after the final attempt fails does the batch surface as a handler failure and stay unacknowledged.
- The checkpoint advances only when a handler attempt succeeds. Failed attempts do not advance the checkpoint, preserving at-least-once delivery.
- Every retry emits a `handler_retry` structured log record with `attempt`, `max_attempts`, `delay_seconds`, and the exception type.
- Retries always sleep synchronously via a swappable `_sleep` hook (defaults to `time.sleep`); tests inject a fake to run in virtual time.

> **Retry vs. reprocessing:** In-tick retries occur within the current lease and do not re-read from the source. Cross-tick reprocessing (Case A / E / F in § 12) still applies when the tick ultimately fails or the process crashes.
### 8.2 Calculate backoff without sleeping

Use the publicly exported `RetryPolicy` to calculate the delay schedule locally,
without running a poller or waiting. For example, with four retries, a base delay
of one second, exponential base two, and a four-second cap:

```python
from azure_functions_db import RetryPolicy

policy = RetryPolicy(
    max_retries=4,
    base_delay_seconds=1.0,
    max_delay_seconds=4.0,
    exponential_base=2.0,
)
print(f"Maximum handler attempts: {policy.max_retries + 1}")
for attempt in range(policy.max_retries):
    delay = policy.delay_for_attempt(attempt)
    print(f"Retry {attempt + 1}: {delay:.1f} seconds")

try:
    RetryPolicy(base_delay_seconds=2.0, max_delay_seconds=1.0)
except ValueError as exc:
    print(f"Invalid policy: {exc}")
```

Output:

```text
Maximum handler attempts: 5
Retry 1: 1.0 seconds
Retry 2: 2.0 seconds
Retry 3: 4.0 seconds
Retry 4: 4.0 seconds
Invalid policy: max_delay_seconds must be >= base_delay_seconds
```

Retry delays are zero-indexed: the first retry uses
`delay_for_attempt(0)`. The runner allows the initial attempt plus at most
`max_retries` additional attempts. It waits only when another retry remains,
and stops on success. A zero retry count means one handler attempt and no retry
delay. The delay method calculates and caps the delay; the runner enforces the
retry count.

This is a calculation example, not a simulated Azure invocation or a change to
checkpoint semantics. Backoff bounds the delay between retries; it does not
make delivery exactly-once. A handler can perform a side effect before it fails,
and the same batch can be attempted again within the tick or replayed after a
crash or failed checkpoint commit. Delivery remains at-least-once, subject to the
source preconditions above; handlers must be idempotent.

## 9. Lease Semantics

A lease is the "write authority for the current poller execution."

Rules:
- Checkpoint commits are forbidden without a valid lease
- Commits with a lower fencing token are rejected
- The runner renews the lease before each batch, before and after retry backoff,
  and immediately before each checkpoint commit. A renewal failure aborts the
  tick without committing that batch.
- Renewal does not run concurrently with a synchronous handler or sleep, so
  `lease_ttl_seconds` must exceed the longest single handler attempt or retry
  delay.

## 10. Visibility Delay

A pseudo trigger is not a real-time push trigger.
The delay is approximately determined by:

```text
visibility_delay ~= schedule_interval + query_time + handler_time + commit_time
```

Users must understand this value when configuring schedules.

## 11. Backfill Mode

Backfill has different semantics from normal operation mode.

- Large-scale historical replay
- Throughput takes priority over high-frequency trigger-like responsiveness
- Should be separable from the normal operational checkpoint

Recommended:
- Use a distinct poller name
- Use a distinct checkpoint namespace

## 12. Failure Matrix

### Case A: Handler Failure
- Checkpoint does not advance
- Can be reprocessed on the next tick

### Case B: Handler Success, Commit Failure
- Batch can be reprocessed
- Duplicates may occur
- Handler success is not acknowledgment

### Case C: Commit Attempt After Lease Loss
- CAS etag mismatch causes automatic commit rejection
- Duplicates possible (another instance reprocesses the same batch)
- Loss prevention takes priority

### Case D: DB Row Updated Again After Being Updated
- Only the latest state may be visible
- Before/after diff depends on the strategy

### Case E: Crash After Fetch but Before Handler Starts
- No checkpoint change
- Same batch reprocessed on next tick
- Duplicates possible, no loss

### Case F: Crash After Partial Side Effects During Handler
- No checkpoint change
- Entire batch reprocessed
- Handler must be idempotent

### Case G: Commit Response Timeout (Ambiguous State)
- Commit success is uncertain
- Resolved by reloading state on the next tick
- Worst case: duplicate, no loss

### Case H: Lease Lost Due to Heartbeat Failure
- Lease already expired even if handler is still running
- CAS fails on commit attempt
- Handler result is discarded; next owner reprocesses

### Case I: Permanently Failing Batch (Poison Message)
- The same batch may be retried indefinitely
- Must be routed to a quarantine sink or requires manual checkpoint advance
- MVP requires operator intervention

## 13. Duplicate and Reprocessing Windows

The following situations produce duplicate or reprocessed events. Handlers MUST be idempotent.

| Window | What Happens | Why | Recommended Handler Behavior |
|--------|-------------|-----|------------------------------|
| Handler success, commit failure (Case B) | Batch reprocessed on next tick | Checkpoint not persisted despite handler completing | Use event_id-based deduplication or upsert |
| Process crash before checkpoint commit (Case E) | Entire batch reprocessed | Crash after fetch/normalize, handler never ran or partially ran | Idempotent side effects or transactional writes |
| Process crash after partial handler (Case F) | Entire batch reprocessed | Handler partially executed but checkpoint never committed | Idempotent side effects or transactional writes |
| Lease lost during processing (Case C/H) | Another instance reprocesses same batch | CAS rejects stale commit; new owner starts fresh | Dedupe via processed-event table |
| Commit timeout / ambiguous (Case G) | Possible duplicate if commit actually succeeded | Response lost; next tick reloads and may re-fetch | Upsert or dedupe at destination |
| Redeployment / restart | Partial batch re-delivered | New instance starts from last committed checkpoint | Same as Case E/F |

> **Key principle**: azure-functions-db-python provides **at-least-once** delivery. Handlers must be idempotent. Use event_id, upsert, or a processed-events table to handle duplicates safely.

## 14. Required User-Facing Disclosure

Must be maintained in README / docs / docstrings:

> azure-functions-db-python is not a native database trigger.
> It is a pseudo trigger framework built on Azure Functions timers.
> The default guarantee is close to at-least-once, and handlers must be idempotent.
