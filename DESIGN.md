# Delivery architecture and protocols

The service uses one active scheduler, direct SQL and short transactions. PostgreSQL is the source of truth for accepted work; process memory owns physical HTTP concurrency, the fairness cursor and endpoint health. The receiver is a separate cooperating application.

## Module responsibilities

| Module | Important functions/classes | Responsibility |
|---|---|---|
| `app/settings.py` | `Settings`, `load_settings` | Bounded tenant configuration, credential hashes and a separate signing key loader |
| `app/api.py` | `AdmissionLimit`, `authenticate`, `read_object`, `create_app` | HTTP admission, identity, bounded raw JSON and route validation |
| `app/db.py` | `make_pool` | Bounded psycopg connections with statement/lock/pool timeouts |
| `app/intake.py` | `create_endpoint`, `publish`, `admission` | Atomic provisioning, routing, admission and receipt acceptance |
| `app/queue_store.py` | `claim_one`, `finish`, `settle`, `sweep`, status/receipt readers | Durable queue transitions, ownership checks and tenant-scoped status |
| `app/dispatcher.py` | `open_scheduler`, `Dispatcher.claim_next`, `step`, `run` | Single scheduler session, FIFO/fair selection and physical worker accounting |
| `app/worker.py` | `make_client`, `send_once` | One outbound request, no SQL or transport retries |
| `app/policy.py` | `http_outcome`, `decision` | Delivery and health rules, deadlines, budgets and jitter |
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
| Claim | Conditional ready-to-leased update and one attempt insert | Before submitting any HTTP work |
| Settle/recover | Conditional delivery update and matching open attempt closure | Before any health signal from settlement |
| Receiver arrival | Arrival counter and bounded fault-row consumption | Before business processing |
| Receiver effect | Unique inbox insert and business increment | Before success headers, gate or post-commit delay |

Publication holds the admission guard while adding new deliveries. Tenant, event and endpoint foreign keys check those parents. Only an attempt references an existing delivery, and the scheduler inserts it in the same transaction as the parent update. The schema has no custom triggers or cascading writes. Terminal transitions release backlog. There is no outbound HTTP or intentional sleep inside a sender transaction. Receiver fault waits also release database connections first.

Each tenant has unique idempotency keys and each event has unique destinations. Composite tenant foreign keys protect event and endpoint relationships. Delivery checks align state with lease and terminal timestamps. The sender runtime role has only SELECT and INSERT on events, endpoints and subscriptions. It can lock the guard, debit tenants and insert or update deliveries and attempts. The API and dispatcher share that role. Dispatcher ownership of updates to existing deliveries is a code rule. The receiver runtime role uses a separate database.

The partial indexes `ready_global` and `ready_tenant` support FIFO and tenant-ordered selection. `expired_leases` indexes the leased subset for recovery. `outstanding_tenant` supports admission counts and the bounded sweep. In an offline plan with 20,000 terminal and 2,000 outstanding rows, PostgreSQL scanned that outstanding index and used a top-100 sort on `COALESCE(lease_until, deadline), id`. A separate ready-deadline index could supply neither that order nor the exhausted-claim condition. The unique `(event_id, endpoint_id)` index also serves receipt lookup and ordering.

Each tenant-scoped status request uses one SQL statement. Age starts at `events.accepted_at`. HTTP `status` comes from the attempt matching the delivery's current count and can be null, including while leased. `last_outcome` holds the last queue decision. Publication receipts contain only immutable identity, destination and acceptance data.

## Scheduler and worker interaction

`open_scheduler` takes session advisory lock `846237190214` on a dedicated autocommit connection. A second owner fails at startup. On a database error the scheduler stops all queue writes, observes outstanding futures without settling them and exits without reconnecting. **Wait for the previous process and all its workers to exit before restarting, including after session loss.** PostgreSQL can release the lock before those workers stop. Stopping the process cannot retract an HTTP request already in transit.

The scheduler thread owns the future map, fairness cursor and circuits. Only this process's pending futures count toward the worker and concurrency limits. A live inherited lease protects its delivery while other ready work can start immediately. The bounded sweep recovers the lease after expiry.

Each step processes completed futures in pending-map order, settles each result synchronously and applies health evidence only after commit. It removes the future, sweeps expired work even when full, then refills free slots. At each slot SQL excludes saturated tenants, the union of saturated and circuit-blocked endpoints, and active delivery IDs before ordering eligible rows. Even with spare capacity at the same endpoint, the active ID check prevents a retry overlapping its own swept call. A running or completed but unprocessed future still occupies all three limits.

FIFO chooses oldest eligible `(available_at,id)`. Fair mode scans the sorted fixed tenant UUID roster strictly after the last successful tenant, wraps once and grants one oldest eligible delivery per turn. Failed searches do not advance the cursor. Restart resets the cursor. Fairness distributes new opportunities; it cannot preempt HTTP requests already using workers. Comparative experiments set tenant/endpoint caps equal to the eight workers so caps do not explain scheduling differences.

SIGTERM and submission failure stop claims and drain pending work on a healthy session. The executor stops before the client and session close. A failed submission leaves its committed lease for recovery and surfaces the failure after drain. An uncertain claim commit never reaches a worker.

The API pool has at most four connections and 16 waiting operations; admission middleware bounds API work at 16. The receiver has four connections and at most 32 admitted requests. Dispatcher HTTP workers use no database connection; the scheduler has one. HTTPX connection limits match worker count. Experiment observers add separate finite connections.

## Claims, settlement and crash recovery

Only the scheduler updates existing queue rows. Intake inserts new deliveries. The status API, metrics and experiment observers use plain reads. HTTP workers return outcomes to the scheduler. Queue fixtures and schema maintenance run offline. This excludes concurrent admin writes, locking reads of queue rows, DDL and overlapping restarts. The queue transitions rely on the row locks taken by their writes.

**Lock-wait counterexample.** Suppose another session holds `SELECT ... FOR UPDATE` on a leased delivery. A conditional update can evaluate the lease while it is live, wait for that unchanged row, then write after expiry without evaluating the predicate again. Supporting such a holder would require locking that row first and checking fresh wall time after the wait. The advisory lock alone cannot exclude an administrator.

After selecting the oldest eligible row, `claim_one` rechecks ready state, due time, deadline and remaining budget using a fresh database clock sample in the update. The returned count, claim time and lease create exactly one attempt. Its primary key is `(delivery_id, claim_number)`. The count starts at zero and increases once per committed claim, including a crash before submission. Experiments record outbound calls separately.

`finish` uses the immutable deadline and claim number from the claim or sweep candidate. Both paths update a leased delivery by ID. Matching `claim_count` identifies the corresponding history row. Settlement requires `lease_until > clock_timestamp()` at the write. Recovery requires `<=` and applies the same retry policy to `lease_expired`. A zero-row update leaves history untouched. Otherwise exactly one matching attempt with `finished_at IS NULL` must close or the transaction rolls back. The attempt records the observed outcome and HTTP status even when the delivery ends for a different reason, such as budget exhaustion.

The sweep rechecks overdue or exhausted ready rows in a single conditional write without creating attempts. It never releases a future or changes circuit health. The crash trial kills the dispatcher after the receiver commits, waits for process exit and restarts against the same durable history. The next claim retains the delivery ID, so the receiver can recognize the duplicate.

## Retry policy and deadlines

The worker sends once and closes the unread response. The rule attached to its outcome gives the sender action and the circuit signal independently.

| Observation | Delivery action | Endpoint evidence |
|---|---|---|
| 2xx | Succeed | Responsive |
| 3xx and 4xx except 408 and 429 | End without following redirects | Responsive |
| 408, 429, 5xx, connection failure, network interruption, remote protocol error, connect/read/write timeout | Consider retry | Failure |
| Local HTTP pool timeout or lease expiry | Consider retry | None |
| Nonfinal or invalid status | End with `unsupported_http_status` | None |

Local configuration and programming exceptions reach the scheduler. It logs the exception type and leaves the lease for recovery. No send, rejected settlement and uncertain commit supply no health evidence.

After a transient result or expiry, the sender checks the claim budget and database time. Full jitter chooses uniformly from `[0, min(cap, base * 2^(claim_number-1))]`. A retry due at or after the deadline becomes dead. Success under a valid lease is accepted even after the delivery deadline. The sender ignores remote retry hints. The intake API still returns short backpressure hints.

Automatic retries keep the delivery ID, payload and original deadline. The claim count never resets. Once a delivery reaches `succeeded` or `dead`, it stays there. Submitting the same accepted key and bytes returns the original receipt without scheduling work. A new publication has its own delivery IDs.

## Endpoint circuit breaker

```mermaid
stateDiagram-v2
    CLOSED --> OPEN: consecutive qualifying failures reach threshold
    OPEN --> HALF_OPEN: cooldown elapsed + old futures drained + one probe submitted
    HALF_OPEN --> CLOSED: accepted healthy HTTP result
    HALF_OPEN --> OPEN: failure / inconclusive result
```

Only accepted, committed settlements inform endpoint health. A 400 probe can close the circuit even as its delivery dies. A final 503 still counts as a failure when the queue records `attempt_limit`. An HTTP read timeout can exhaust that same budget even though the receiver has already committed the effect. Old requests finishing while OPEN cannot close the circuit or extend its cooldown.

OPEN suppresses claims without changing delivery timestamps, budgets or identity. Once monotonic time reaches the cooldown boundary and all old futures have drained, the next eligible delivery under either policy can probe. With no such row the endpoint stays OPEN and reserves no worker or attempt. After claim commit, successful submission and insertion into pending, the scheduler switches to HALF_OPEN before selecting another slot. Only that future can resolve the probe, even after a sweep. Probe exceptions, neutral results and rejected stale settlements reopen for a full cooldown with the count unchanged. A submission failure leaves OPEN and stops dispatch. A database settlement error is fatal before circuit state changes.

State resets on restart. Deadlines still expire during OPEN. The circuit also blocks newly published work for that endpoint. Fewer failed calls can free worker capacity, but cooldown can delay recovery and increase unhealthy-delivery latency.

## Receiver deduplication and faults

The dispatcher and receiver share one map of tenant signing keys, separate from bearer credentials. HMAC-SHA256 covers ASCII `v1.{unix_seconds}.{canonical_path}.{endpoint_uuid}.{delivery_uuid}.` followed by unchanged body bytes. The receiver selects the key by tenant, requires the exact raw `/hooks/<tenant-uuid>/<slug>` path without a query, and checks one of each versioned header, lowercase canonical UUIDs and a ±300-second timestamp window. It compares the hex digest in constant time before recording any arrival. Fresh attempts re-sign the payload. Standalone HTTPX requests avoid cookie forwarding, disable environment proxies and redirects, and close responses without buffering.

The receiver first commits verified arrival evidence independently, then inserts `(endpoint_id,delivery_id)` into its inbox and increments business effects only if that insert is new, in the same transaction. Concurrent duplicates contend on the unique key. Rollback removes both the inbox insert and mutation. A lost response after commit can trigger another HTTP request; the duplicate returns success without repeating the local effect.

Only tests and the disposable lab enable SQL faults. The lab sets `LOCAL_DEMO=1` and `RECEIVER_FAULTS=1` for its receiver and uses its own database connection for control. The normal Compose receiver has no fault switch or HTTP control route.

The arrival upsert returns the receiver database time used for the decision. The receiver logs that time and simulated status before waiting. Every verified arrival in `[outage_start, outage_end)` gets a pre-business 503. Other arrivals consume any one-shot gate or lost-reply delay under the same row lock as the fault check. Those waits begin only after the inbox and effect commit. Slow headers apply to both responses. Each delay, outage and gate wait is bounded to 30 seconds. Sleeps hold no pool connection. A disposable test forces a database constraint violation to exercise rollback.

Retained inbox keys protect local effects, not arbitrary external side effects. Attempt and inbox rows remain stored. A retention policy would need to cover the retry horizon and late requests because sender lease expiry does not cancel remote work.

## Audit and measurement boundaries

[Audit evidence](experiments/AUDIT.md) maps invariants to tests. [Experiment methodology](experiments/README.md) defines cohorts, metrics and reproduction. The runner wraps the dispatcher to seed jitter, release preloaded work and observe outbound calls; scheduling and SQL paths are unchanged.

The accepted trade-offs are single-dispatcher operation, serialized admission, PostgreSQL queue scans, no ordering promise, finite retries/deadlines, local receiver URLs, immutable subscriptions and process-local circuits. HTTP phase timeouts cannot enforce a total duration against a trickling server. Run the demo only in a trusted local environment.
