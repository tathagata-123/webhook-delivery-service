# Delivery architecture and protocols

The service uses one active scheduler, direct SQL and short transactions. PostgreSQL is the source of truth for accepted work; process memory owns physical HTTP concurrency, the fairness cursor and endpoint health. The receiver is a separate cooperating application.

## Module responsibilities

| Module | Important functions/classes | Responsibility |
|---|---|---|
| `app/settings.py` | `Settings`, `load_settings` | Bounded tenant configuration, credential hashes and a separate signing key loader |
| `app/api.py` | `AdmissionLimit`, `authenticate`, `read_object`, `create_app` | HTTP admission, identity, bounded raw JSON and route validation |
| `app/db.py` | `make_pool` | Bounded psycopg connections with statement/lock/pool timeouts |
| `app/intake.py` | `create_endpoint`, `publish`, `admission` | Atomic provisioning, routing, admission and receipt acceptance |
| `app/queue_store.py` | `claim_one`, `finish_locked`, `settle`, `sweep`, status/receipt readers | Durable queue transitions, ownership checks and tenant-scoped status |
| `app/dispatcher.py` | `open_scheduler`, `Dispatcher.claim_next`, `step`, `run` | Single scheduler session, FIFO/fair selection and physical worker accounting |
| `app/worker.py` | `make_client`, `send_once` | One outbound request, no SQL or transport retries |
| `app/policy.py` | `http_outcome`, `retry_after_at`, `decision` | Retry classification, deadlines, budgets, jitter and Retry-After |
| `app/circuit_breaker.py` | `health`, `CircuitBreaker` | Endpoint health evidence, cooldown and single-probe state machine |
| `app/signing.py` | `signed_headers` | Versioned HMAC over the canonical path, identities, timestamp and exact payload bytes |
| `app/metrics.py` | `emit`, `summary` | Bounded JSON events and a read-only DB summary |
| `receiver/app.py` | `verify`, `receive`, `create_app` | Independent verification, transactional deduplication and local faults |
| `scripts/` | fixtures, bootstrap, receiver initialization, subscription demonstration | Reproducible provisioning and selective fan-out |
| `experiments/` | `run.py`, `workload.py`, `report.py` | Disposable environments, bounded workloads and measured evidence |

## Event ingestion and subscriptions

1. `AdmissionLimit` immediately rejects excess concurrent API requests. Authentication maps a hashed bearer token to a provisioned tenant; request fields never select the tenant. Foreign and unknown UUIDs produce the same 404.
2. `read_object` validates JSON content type and reads at most 65,536 bytes within a finite body timeout, including chunked or understated-length bodies. It preserves the raw bytes; JSON formatting is significant for idempotency/signatures.
3. `publish` obtains `admission_guard FOR UPDATE`. At READ COMMITTED, the next statement sees the previous holder's commit. A tenant/idempotency-key hit compares exact bytes and returns its original receipt before quotas, type validation or routing. Different bytes return 409.
4. For a new event, validate its required type and select exact or wildcard subscriptions using `EXISTS`. A destination is included once even if multiple subscription rows match. An empty match returns 422 without consuming a token.
5. `admission` counts all ready and leased deliveries, including delayed retries. Check matched fan-out against tenant and global limits. Compute token refill using database time after the guard; a backward clock cannot mint tokens. A publication costs one token regardless of fan-out.
6. Insert event, every matched destination and token debit in one transaction. Return a receipt only after commit. Later creation cannot change that destination set. Errors before commit roll back the transaction. A lost commit reply leaves the result uncertain, so retry with the same client key and bytes.

Endpoint creation and publication each fetch the singleton in a separate locking statement and fail with 503 if it is missing. The API matches the original URL against the literal `http://receiver:9000/hooks/<authenticated-uuid>/` prefix and one `[a-z][a-z0-9_]{0,31}` slug. It rebuilds the destination from those parts. Under the guard a repeated URL returns 409 before the tenant cap check. A fresh endpoint ID and all subscriptions commit together. Supply 1–16 distinct types with 1–64 characters matching `[a-z]+(?:_[a-z]+)*`. Only subscriptions allow a lone `*`.

## Database boundaries and invariants

| Operation | Locks/writes | Commit boundary |
|---|---|---|
| Create/publish | Admission guard; endpoint/subscription or event/delivery/token writes | Before HTTP receipt |
| Claim | One ready delivery row via `FOR UPDATE SKIP LOCKED`; delivery and attempt | Before submitting any HTTP work |
| Settle/recover | One delivery row; fenced delivery and corresponding attempt closure | Before health state is updated |
| Receiver arrival | Arrival counter and bounded fault-row consumption | Before business processing |
| Receiver effect | Unique inbox insert and business increment | Before success headers, gate or post-commit delay |

Publication holds the admission guard while adding new deliveries. Only the scheduler locks existing delivery rows during normal operation. Terminal transitions release backlog. There is no outbound HTTP or intentional sleep inside a sender transaction. Receiver fault waits also release database connections first.

Each tenant has unique idempotency keys and each event has unique destinations. Attempt generations and claim numbers are each unique within a delivery. Composite tenant foreign keys protect event and endpoint relationships. Delivery checks align state with lease/terminal timestamps. The sender runtime role has only SELECT and INSERT on events, endpoints and subscriptions. It can lock the guard and debit tenants. The API and dispatcher share that role. Dispatcher ownership of updates to existing deliveries is a code rule. The receiver runtime role uses a separate database. SQL values are parameterized; dynamic identifiers in provisioning use `psycopg.sql`.

Partial `ready_global` and `ready_tenant` indexes support ordering; `expired_leases` and `ready_deadlines` support sweeping; `outstanding_tenant` supports admission counts and `event_deliveries` supports receipts.

Each tenant-scoped status request uses one SQL statement, so the state, claim count and last decision share one READ COMMITTED snapshot. Event status includes the current state of each destination in receipt order. Publication receipts contain only immutable identity, destination and acceptance data.

## Scheduler and worker interaction

`open_scheduler` holds a dedicated autocommit session advisory lock for the entire dispatcher lifetime. Connection loss is fatal: stop claiming, observe existing futures, then exit. There is no silent reconnection that could overlap another dispatcher.

The scheduler thread alone owns the bounded future map. Before each new claim it computes saturated tenants/endpoints and active delivery IDs from **physical pending futures**. It applies these filters in SQL before ordering; a blocked old endpoint cannot hide eligible later work. Expired-but-still-running futures continue consuming global, tenant and endpoint capacity. The same delivery cannot be resubmitted while its old local future exists.

FIFO chooses oldest eligible `(available_at,id)`. Fair mode scans the sorted fixed tenant UUID roster strictly after the last successful tenant, wraps once and grants one oldest eligible delivery per turn. Failed searches do not advance the cursor. Restart resets the cursor. Fairness distributes new opportunities; it cannot preempt HTTP requests already using workers. Comparative experiments set tenant/endpoint caps equal to the eight workers so caps do not explain scheduling differences.

Each step observes completed futures, settles results, sweeps bounded expired work even if all workers are occupied, then claims into free slots. On startup, inherited leases must be recovered/closed before any new work starts. SIGTERM stops claims and drains futures. Submission failure stops new work; a committed orphan claim remains recoverable. Uncertain COMMIT acknowledgement never escapes as a claim for sending.

The API pool has at most four connections and 16 waiting operations; admission middleware bounds API work at 16. The receiver has four connections and at most 32 admitted requests. Dispatcher HTTP workers use no database connection; the scheduler has one. HTTPX connection limits match worker count. Experiment observers add separate finite connections.

## Claims, settlement and crash recovery

A claim locks a ready due row, rechecks deadline/budget using `clock_timestamp()`, increments `generation` and `claim_count`, sets a lease and inserts its attempt in one transaction. A confirmed claim does **not** prove an HTTP request was sent. `attempts.started_at` is reserved and remains NULL; experiments instrument outbound calls separately.

Settlement locks the row and requires `state=leased`, the same generation, and `lease_until > clock_timestamp()` at the UPDATE. Time at the actual update matters: a finalizer that started before expiry but waited for a lock must still be rejected. The delivery transition and closing exactly one open attempt commit together. A failed fence changes neither the delivery nor its attempt.

The bounded sweeper discovers expired leases or exhausted/overdue ready work, then rechecks each under a row lock. Expiry is a transient `lease_expired` outcome, subject to the same retry budget/deadline. Recovery preserves logical delivery identity and any later claim increments generation. The original worker's late result cannot settle after expiry or after a newer claim.

The crash experiment kills the dispatcher after the receiver commits an effect; PostgreSQL and the receiver continue running. Recovery produces a duplicate request and one committed effect. Separate PostgreSQL tests verify stale-result fencing after a newer generation is claimed, and budget exhaustion when a crash leaves a final claim unsent.

## Retry policy and deadlines

2xx succeeds. HTTP 408, 429 and 5xx, network interruptions, connection failures and timeouts are transient. Other statuses (including redirects) are terminal; redirects are never followed. Missing signing secrets, invalid destinations and certificate verification failures are terminal configuration errors. Unexpected worker errors remain visible and leave the lease for recovery.

Full jitter chooses uniformly from `[0, min(cap, base * 2^(claim_number-1))]`. Valid Retry-After delta/date hints on 429/503 are lower bounds; malformed hints are ignored and enormous valid hints cannot wrap into an early retry. A retry due at or after the deadline becomes dead. Success under a valid lease is accepted even after the delivery deadline.

Automatic retries keep the delivery ID, payload and original deadline. The claim count never resets. Once a delivery reaches `succeeded` or `dead`, it stays there. Submitting the same accepted key and bytes returns the original receipt without scheduling work. A new publication has its own delivery IDs.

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

State resets on restart. Deadlines still expire during OPEN. The circuit also blocks newly published work for that endpoint. Fewer failed calls can free worker capacity, but cooldown can delay recovery and increase unhealthy-delivery latency.

## Receiver deduplication and faults

The dispatcher and receiver share one map of tenant signing keys, separate from bearer credentials. HMAC-SHA256 covers ASCII `v1.{unix_seconds}.{canonical_path}.{endpoint_uuid}.{delivery_uuid}.` followed by unchanged body bytes. The receiver selects the key by tenant, requires the exact raw `/hooks/<tenant-uuid>/<slug>` path without a query, and checks one of each versioned header, lowercase canonical UUIDs and a ±300-second timestamp window. It compares the hex digest in constant time before recording any arrival. Fresh attempts re-sign the payload. Standalone HTTPX requests avoid cookie forwarding, disable environment proxies and redirects, and close responses without buffering.

The receiver first commits verified arrival evidence independently, then inserts `(endpoint_id,delivery_id)` into its inbox and increments business effects only if that insert is new, in the same transaction. Concurrent duplicates contend on the unique key. Rollback removes both the inbox insert and mutation. A lost response after commit can trigger another HTTP request; the duplicate returns success without repeating the local effect.

Only the tests and lab configure faults through SQL in their disposable receiver databases. Fault processing requires `LOCAL_DEMO=1` and `RECEIVER_FAULTS=1`. There is no HTTP control route. `statuses` holds at most 32 pre-business errors; `slow_headers` delays both error and success headers; `commit_delay` is a one-shot delay after committing; `rollback_once` rolls back a new effect; `gate_once` waits after commit for external release, at most 30 seconds. Faults are consumed under a short row lock and waits hold no connection.

Retained inbox keys protect local effects, not arbitrary external side effects. Attempt and inbox rows remain stored. A retention policy would need to cover the retry horizon and late requests because sender lease expiry does not cancel remote work.

## Audit and measurement boundaries

[Audit evidence](experiments/AUDIT.md) maps invariants to tests. [Experiment methodology](experiments/README.md) defines cohorts, metrics and reproduction. The runner wraps the dispatcher to seed jitter, release preloaded work and observe outbound calls; scheduling and SQL paths are unchanged.

The accepted trade-offs are single-dispatcher operation, serialized admission, PostgreSQL queue scans, no ordering promise, finite retries/deadlines, local receiver URLs, immutable subscriptions and process-local circuits. HTTP phase timeouts cannot enforce a total duration against a trickling server. Run the demo only in a trusted local environment.
