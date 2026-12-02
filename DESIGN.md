# Delivery protocol and code-reading guide

The service deliberately uses one active scheduler, direct SQL and short transactions. PostgreSQL is the source of truth for accepted work; process memory owns only physical HTTP concurrency, the fairness cursor and endpoint health. The receiver is a separate cooperating application.

## Module responsibilities

| Module | Important functions/classes | Responsibility |
|---|---|---|
| `app/settings.py` | `Settings`, `load_settings` | Bounded trusted configuration; alias-to-URL bindings and tenant credential hashes |
| `app/api.py` | `AdmissionLimit`, `authenticate`, `read_object`, `create_app` | HTTP admission, identity, bounded raw JSON and route validation |
| `app/db.py` | `make_pool` | Bounded psycopg connections with statement/lock/pool timeouts |
| `app/intake.py` | `register_endpoint`, `publish`, `admission`, `replay` | Atomic provisioning, routing, receipt acceptance and replay admission |
| `app/queue_store.py` | `claim_one`, `finish_locked`, `settle`, `sweep`, status/receipt readers | Durable queue transitions, ownership checks and tenant-scoped history |
| `app/dispatcher.py` | `open_scheduler`, `Dispatcher.claim_next`, `step`, `run` | Single scheduler session, FIFO/fair selection and physical worker accounting |
| `app/worker.py` | `make_client`, `send_once` | One outbound request, no SQL or transport retries |
| `app/policy.py` | `http_outcome`, `retry_after_at`, `decision` | Retry classification, deadlines, budgets, jitter and Retry-After |
| `app/circuit_breaker.py` | `health`, `CircuitBreaker` | Endpoint health evidence, cooldown and single-probe state machine |
| `app/signing.py` | `signed_headers` | Versioned HMAC over exact identity/timestamp/payload bytes |
| `app/metrics.py` | `emit`, `summary` | Bounded JSON events and a read-only DB summary |
| `receiver/app.py` | `verify`, `receive`, `create_app` | Independent verification, transactional deduplication and local faults |
| `receiver/observe.py` | `main` | Evidence queries through a SELECT-only receiver credential |
| `scripts/` | fixtures, bootstrap, receiver initialization, demonstrations | Reproducible provisioning and focused end-to-end examples |
| `experiments/` | `run.py`, `workload.py`, `report.py` | Disposable environments, bounded workloads and measured evidence |

## One event through ingestion

1. `AdmissionLimit` immediately rejects excess concurrent API requests. Authentication maps a hashed bearer token to a provisioned tenant; request fields never select the tenant. Foreign and unknown UUIDs produce the same 404.
2. `read_object` validates JSON content type and reads at most 65,536 bytes within a finite body timeout, including chunked or understated-length bodies. It preserves the raw bytes; JSON formatting is significant for idempotency/signatures.
3. `publish` obtains `admission_guard FOR UPDATE`. At READ COMMITTED, the next statement sees the previous holder's commit. A tenant/idempotency-key hit compares exact bytes and returns its original receipt before quotas, type validation or routing. Different bytes return 409.
4. For a new event, validate its optional type and select exact or wildcard subscriptions using `EXISTS`. A destination is included once even if multiple subscription rows match. No endpoints/no matches reject without consuming a token.
5. `admission` counts all ready and leased deliveries, including delayed retries. Check matched fan-out against tenant and global limits. Compute token refill using database time after the guard; a backward clock cannot mint tokens. A publication costs one token regardless of fan-out.
6. Insert event, every matched destination and token debit in one transaction. Return a receipt only after commit. Later registration cannot change that destination set. Any failure rolls back all rows and the debit.

Registration takes the same guard, checks endpoint count and binding identity, and inserts its immutable subscription set atomically. Ordinary types are case-sensitive ASCII `[A-Za-z0-9][A-Za-z0-9._-]{0,63}`; 1–16 distinct subscriptions are allowed and `*` must stand alone. Missing event type matches only `*`. Existing accepted legacy bytes still resolve before new-event validation.

## Database boundaries and invariants

| Operation | Locks/writes | Commit boundary |
|---|---|---|
| Register/publish | Admission guard; endpoint/subscription or event/delivery/token writes | Before HTTP receipt |
| Replay | Guard, then delivery row; replay receipt, run and token update | Before replay response |
| Claim | One ready delivery row via `FOR UPDATE SKIP LOCKED`; delivery and attempt | Before submitting any HTTP work |
| Settle/recover | One delivery row; fenced delivery and corresponding attempt closure | Before health state is updated |
| Receiver arrival | Arrival counter and bounded fault-row consumption | Before business processing |
| Receiver effect | Unique inbox insert and business increment | Before success headers, gate or post-commit delay |

Admission and replay consistently lock guard before delivery. The scheduler locks delivery rows without acquiring the guard, so it cannot invert that order. Terminal transitions only release backlog; increases are guarded. There is no outbound HTTP or intentional sleep inside a sender transaction. Receiver fault waits also release database connections first.

Keys and constraints enforce unique tenant/idempotency keys, event/endpoint destinations and delivery/generation attempts. Composite tenant foreign keys protect event and endpoint relationships. Delivery checks align state with lease/terminal timestamps. Triggers prohibit changes/deletion of accepted events, bindings and existing subscription rows. Runtime APIs expose no subscription mutation. SQL values are parameterized; dynamic identifiers in provisioning use `psycopg.sql`.

Partial `ready_global` and `ready_tenant` indexes support ordering; `expired_leases` and `ready_deadlines` support sweeping; `outstanding_tenant` supports admission counts and `event_deliveries` supports receipts. The lab records a representative `EXPLAIN (ANALYZE, BUFFERS)` of the actual claim-selection shape, rather than asserting an index is always optimal for tiny tables.

## Scheduler and worker interaction

`open_scheduler` holds a dedicated autocommit session advisory lock for the entire dispatcher lifetime. Connection loss is fatal: stop claiming, observe existing futures, then exit. There is no silent reconnection that could overlap another dispatcher.

The scheduler thread alone owns the bounded future map. Before each new claim it computes saturated tenants/endpoints and active delivery IDs from **physical pending futures**. It applies these filters in SQL before ordering; a blocked old endpoint cannot hide eligible later work. Expired-but-still-running futures continue consuming global, tenant and endpoint capacity. The same delivery cannot be resubmitted while its old local future exists.

FIFO chooses oldest eligible `(available_at,id)`. Fair mode scans the sorted fixed tenant UUID roster strictly after the last successful tenant, wraps once and grants one oldest eligible delivery per turn. Failed searches do not advance the cursor. Restart resets the cursor. Fairness distributes new opportunities; it cannot preempt HTTP requests already using workers. Comparative experiments set tenant/endpoint caps equal to the eight workers so caps do not explain scheduling differences.

Each step observes completed futures, settles results, sweeps bounded expired work even if all workers are occupied, then claims into free slots. On startup, inherited leases must be recovered/closed before any new work starts. SIGTERM stops claims and drains futures. Submission failure stops new work; a committed orphan claim remains recoverable. Uncertain COMMIT acknowledgement never escapes as a claim for sending.

The API pool has at most four connections and 16 waiting operations; admission middleware bounds API work at 16. The receiver has four connections and at most 32 admitted requests. Dispatcher HTTP workers use no database connection; the scheduler has one. HTTPX connection limits match worker count. Experiment observers add separate finite connections.

## Claims, settlement and crash recovery

A claim locks a ready due row, rechecks deadline/budget using `clock_timestamp()`, increments lifetime `generation` and per-run `claim_count`, sets a lease and inserts its attempt in one transaction. A confirmed claim does **not** prove an HTTP request was sent. `attempts.started_at` is reserved and remains NULL; experiments instrument outbound calls separately.

Settlement locks the row and requires `state=leased`, the same generation, and `lease_until > clock_timestamp()` at the UPDATE. Time at the actual update matters: a finalizer that started before expiry but waited for a lock must still be rejected. The delivery transition and closing exactly one open attempt commit together. A failed fence changes neither the delivery nor its attempt.

The bounded sweeper discovers expired leases or exhausted/overdue ready work, then rechecks each under a row lock. Expiry is a transient `lease_expired` outcome, subject to the same retry budget/deadline. Recovery preserves logical delivery identity and any later claim increments generation. The original worker's late result cannot settle after expiry or after a newer claim.

The crash experiment kills only the dispatcher after a receiver gate proves a committed lease and receiver effect. PostgreSQL and receiver continue running. Lease recovery and a duplicate request lead to success with one effect. Separate real-PostgreSQL tests explicitly claim generation 1, recover, claim generation 2, reject generation 1 settlement and verify generation 2 remains unchanged. Pre-send crash coverage verifies a committed but unsent final claim can correctly exhaust its run.

## Retry policy, deadlines and replay

2xx succeeds. HTTP 408, 429 and 5xx, network interruptions, connection failures and timeouts are transient. Other statuses (including redirects) are terminal; redirects are never followed. Missing signing secrets, invalid destinations and certificate verification failures are terminal configuration errors. Unexpected worker errors remain visible and leave the lease for recovery.

Full jitter chooses uniformly from `[0, min(cap, base * 2^(claim_number-1))]`. Valid Retry-After delta/date hints on 429/503 are lower bounds; malformed hints are ignored and enormous valid hints cannot wrap into an early retry. A retry due at or after the deadline becomes dead. Success under a valid lease is accepted even after the run's start deadline.

Replay requires tenant ownership, operator authentication, a dead delivery, the expected run and age within the configured horizon from original creation. Guard-serialized admission reserves one backlog slot and token. Identity, endpoint, payload and lifetime generation are preserved; the run increments and its claim count resets. A unique `(delivery_id,from_run)` audit receipt makes repeated replay commands idempotent even after that replayed run finishes or quotas fill. Replayed work still respects circuits, normal scheduling and deadlines.

## Endpoint circuit breaker

```mermaid
stateDiagram-v2
    CLOSED --> OPEN: consecutive qualifying failures reach threshold
    OPEN --> HALF_OPEN: cooldown elapsed + old futures drained + one probe submitted
    HALF_OPEN --> CLOSED: accepted healthy HTTP result
    HALF_OPEN --> OPEN: failure / inconclusive result
```

Only accepted, committed settlements provide health evidence. Retryable HTTP responses and timeout/connection failures qualify as failures; terminal HTTP responses still demonstrate responsiveness and reset/close the circuit. Configuration/TLS errors and unknown local outcomes are neutral. Old requests finishing while OPEN cannot close it or extend its cooldown.

OPEN filters the endpoint from claims without changing delivery timestamps, budgets or identity. When cooldown expires, every old local future must also drain before a probe is permitted. The scheduler changes to HALF_OPEN only after successful submission and recomputes blocking before the next slot; HALF_OPEN permits no additional claim. Probe exceptions, neutral results and rejected stale settlements reopen for a full cooldown. A submission failure leaves OPEN and stops dispatch. A database settlement error is fatal before circuit state changes.

State is process-local and resets on restart. Deadlines still expire during OPEN; manual replay is not an escape hatch. Fewer failed calls can free worker capacity, but cooldown can delay recovery and increase unhealthy-delivery latency. See measured paired results rather than assuming every workload benefits.

## Receiver deduplication and faults

HMAC covers `v1.timestamp.endpoint_id.delivery_id.` followed by exact raw payload bytes. Verification checks one copy of each identity header, canonical UUID/timestamp, the route's endpoint identity, signature and a ±300-second timestamp window before recording a verified arrival. Fresh attempts re-sign the retained payload with a fresh timestamp. A standalone HTTPX request avoids cross-tenant cookie forwarding; response bodies are closed without buffering.

The receiver first commits verified arrival evidence independently, then inserts `(endpoint_id,delivery_id)` into its inbox and increments business effects only if that insert is new, in the same transaction. Concurrent duplicates contend on the unique key. Rollback removes both the inbox insert and mutation. A lost response after commit can trigger another HTTP request; the duplicate returns success without repeating the local effect.

Fault controls require `LOCAL_DEMO=1`, `RECEIVER_FAULTS=1` and a separate control token. `statuses` holds at most 32 pre-business errors; `slow_headers` delays both error and success headers; `commit_delay` is a one-shot delay after committing; `rollback_once` rolls back a new effect; `gate_once` waits after commit for external release, at most 30 seconds. Faults are consumed under a short row lock and waits hold no connection. Phase 4 corrected scripted errors previously bypassing `slow_headers`, with a real HTTP timeout regression test.

Retained inbox keys protect local effects, not arbitrary external side effects. History/inbox cleanup is intentionally absent. Any future retention policy would have to cover replay age plus late remote requests; sender lease expiry does not cancel remote work.

## Audit and measurement boundaries

[Audit evidence](experiments/AUDIT.md) maps invariants to tests. [Experiment methodology](experiments/README.md) defines cohorts, metrics and reproduction. No new product functionality or infrastructure was added for Phase 4. The runner wraps the existing dispatcher only to seed jitter, release preloaded work and observe outbound calls; scheduling and SQL paths are unchanged.

The accepted trade-offs are single-dispatcher operation, serialized admission, PostgreSQL queue scans, no ordering promise, finite retries/deadlines, trusted aliases, immutable subscriptions and process-local circuits. HTTP phase timeouts cannot enforce a total duration against a trickling server. The public demo is not a production security or deployment recipe.

## Recommended code-reading order

1. Read `sql/sender.sql`, then `Settings`/`load_settings` to understand persistent identity, queue state and trusted configuration.
2. Follow `app.api.create_app` → `authenticate`/`read_object` → `intake.publish` → `admission` → `queue_store.receipt` for one accepted event. Read `register_endpoint` alongside subscription SQL.
3. Follow `dispatcher.open_scheduler` → `Dispatcher.step`/`claim_next` → `queue_store.claim_one` to see a durable claim become a physical worker future.
4. Read `worker.send_once` → `signing.signed_headers` → `receiver.verify`/`receive` for the HTTP boundary and receiver transaction.
5. Return through `policy.http_outcome`/`decision` → `queue_store.settle`/`finish_locked`; then read `sweep` for a crash and late result.
6. Read `CircuitBreaker` and `intake.replay`, then `delivery_status` to connect failures, recovery, operator commands and audit history.
7. Read `tests/test_queue.py`, `test_dispatcher.py`, `test_intake.py`, `test_subscriptions.py` and `test_receiver.py`; finish with `experiments/run.py` and the raw measurements. Use the scenarios to explain the invariants in your own words.
