# Where a webhook can fail

The sender commits work in PostgreSQL. The scheduler owns existing queue rows and accounts for physical calls in memory. The cooperating receiver has its own role, database and commit boundary. The [local measurements](experiments/README.md) exercise gaps between those boundaries.

## Admission and frozen receipts

[The API](app/api.py) authenticates a bearer token against the fixed tenant roster. It admits up to 16 concurrent requests and reads at most 65,536 bytes of UTF-8 JSON within five seconds. Database work runs in threads with a four-connection pool. A busy API, a pool timeout or a lock timeout can return 503 before a backlog check. The receiver has a separate four-connection pool and a 32-request admission limit.

[Endpoint creation and publication](app/intake.py) each take the singleton `admission_guard` row with a separate `SELECT … FOR UPDATE`. Under READ COMMITTED, the next statement sees the previous holder's commit. Two publishers competing for the last slot cannot both reserve it. Endpoint creation races resolve to either the prior or the complete new set of subscriptions. The cost is contention even between unrelated tenants. The guard does not block the scheduler from finishing work, so a count can conservatively reject work just as space becomes free.

- Create a unique tenant URL and all subscriptions in one transaction. The path must be `http://receiver:9000/hooks/<tenant-uuid>/<slug>` with the authenticated canonical UUID and a slug matching `[a-z][a-z0-9_]{0,31}`. Duplicate URL gives 409 before the endpoint cap check. Choose 1–16 distinct types matching `[a-z]+(?:_[a-z]+)*` with 1–64 characters, or a lone `*`.
- Publish with a 1–128 character visible ASCII key. For an existing tenant/key, compare the original bytes before routing or quota checks. Return the same event ID, acceptance time and delivery list ordered by endpoint ID, or 409 for a conflicting body. New subscriptions never expand an old receipt.
- For a new key, require an event type and use `EXISTS` for exact or wildcard matches. No match leaves the key free. Charge backlog for **each destination** and rate for **one event**. Count ready work including delayed retries, plus leased work. At fresh database time after the lock, add elapsed seconds times refill rate up to the burst. Clamp negative elapsed time to zero and never move the refill timestamp backwards.
- Insert the event and every delivery and update the token balance before commit. Failure on the second delivery or after the debit rolls back all three writes. If the commit acknowledgement is lost, resubmit the same bytes and key to resolve the uncertainty.

[Sender constraints](sql/sender.sql) enforce tenant-scoped references, unique keys and unique event destinations. Ready indexes support global and per-tenant choice. Partial indexes narrow outstanding counts and lease sweeps. Each tenant-scoped status query uses a single statement. The latest attempt may have no HTTP status. The delivery's last decision can differ from that attempt's observed outcome.

## Queue ownership and time

[`open_scheduler`](app/dispatcher.py) takes session advisory lock `846237190214` on a dedicated autocommit connection. A second scheduler fails startup. Only this thread updates existing deliveries and attempts. The API inserts new work, observers use ordinary reads and workers never access SQL. The API and scheduler share the sender runtime role, so exclusive writing is a code and operations rule.

**Keep other writes, locking reads and schema maintenance offline.** A conditional update can test a live lease, block behind a locking reader, then update the unchanged row after expiry without retesting its predicate. The advisory lock only coordinates cooperating schedulers. The timing rules below rely on the absence of that conflicting row locker. A predicate check also precedes commit, so the lease boundary is evaluated at the write.

| Transition in [queue_store.py](app/queue_store.py) | Check and atomic writes |
|---|---|
| Ready → leased | Pick the oldest eligible `(available_at, id)`. In the update sample fresh database time and recheck ready state, due time, start deadline and claim budget. Increment the count, set the lease and insert the matching open attempt in one transaction. |
| Leased → succeeded, ready or dead | Match delivery ID, leased state and claim number. Require `lease_until > clock_timestamp()` for settlement. Close exactly one open history row with the observed outcome and status in the same transaction. |
| Expired lease → ready or dead | Recheck the opposite boundary, including equality. Close the attempt as `lease_expired` under the same retry policy. A stale worker changes nothing. |
| Overdue or exhausted ready → dead | Recheck eligibility in a conditional update. No attempt is created. A sweep selects at most 100 candidates by default, even when all workers are busy. |

A missed conditional update leaves history unchanged. A missing attempt insert or closure rolls back the delivery change. Terminal states are final. The claim count only increases, so an old completion cannot settle a reclaimed delivery.

**Commit before HTTP.** The claim escapes to the thread pool only after successful commit. A crash before submission can consume a claim without making a call. An uncertain commit stops scheduling without submitting that claim. The pool can queue a task before `submit` raises. Each worker waits until the scheduler registers its future and any circuit probe. On failure the scheduler cancels that permission to send, stops new claims, drains pending workers and leaves the lease for recovery.

SIGTERM and SIGINT only set a main-thread flag. The scheduler checks it between bounded waits and drains registered work on a healthy session. A fatal database error stops further writes and health decisions. The process observes outstanding futures without reconnecting.

Wait for process and worker exit before starting a replacement. Losing the session can release the lock earlier. A replacement may process unrelated work while inherited leases expire. It cannot cancel requests already sent. The [Phase 09 timeout](experiments/AUDIT.md#phase-09) predates the shutdown flag and submission gate. The [corrected scheduler checks](experiments/README.md#scheduler-verification) cover idle shutdown, lock reacquisition and rejection after enqueue.

## Selecting the next call

Each step observes completed futures in pending-map order, settles them, removes them, sweeps expired rows and fills free slots. Before **every** claim, filter saturated tenants, saturated or circuit-blocked endpoints and active delivery IDs. Only then choose the oldest eligible row.

- **FIFO** compares all eligible rows. **Fair** scans the sorted tenant UUID roster after the last successful tenant, wrapping once and skipping ineligible tenants. Each turn grants one oldest eligible claim. An empty search leaves the cursor in place. Restart resets it. This shares new starts without preemption or an ordering guarantee.
- **Concurrency caps** count all submitted futures until the scheduler removes them, including a completed result awaiting observation. A sweep can return an expired delivery to ready while its HTTP call still runs. It still occupies a worker and both caps. The active-ID exclusion prevents another local attempt for that delivery even with spare cap space. An inherited lease has no future in the replacement process.
- Caps isolate a slow tenant or a slow sibling endpoint but can leave workers idle. Fair rotation alone cannot free occupied slots. Breakers act on failure evidence, so a slow 204 does not open one.

## Retry budget and endpoint health

[Each worker](app/worker.py) sends one signed request through synchronous HTTPX with connection limits matching the pool size, no transport retries, redirects, environment proxies or cookie reuse. It closes the unread response. Connect, read, write and pool timeouts are 2, 5, 5 and 1 seconds. A trickling peer can exceed these as a total duration.

| Observation | [Delivery decision](app/policy.py) | Endpoint evidence |
|---|---|---|
| 2xx | Succeed | Responsive |
| 3xx and 4xx except 408 and 429 | Dead | Responsive |
| 408, 429, 5xx, connection failure, interruption, remote protocol error or connect/read/write timeout | Consider retry | Failure |
| HTTP pool timeout | Consider retry | Neutral |
| Invalid or nonfinal status | Dead | Neutral |
| Lease expiry | Consider retry | No health update |

For a transient outcome, check remaining claims and the original start deadline. Draw full jitter uniformly from zero through `min(cap, base × 2^(claim_number − 1))`. A retry due at or beyond the deadline dies. The deadline limits new claims. Success while a lease is live can still settle after that deadline. Remote retry hints do not set the schedule. Local admission can return `Retry-After`.

[The breaker](app/circuit_breaker.py) tracks each endpoint in scheduler memory. In CLOSED, committed qualifying failures accumulate, responsive results clear the count and neutral results leave it alone. A final 503 still counts even if its delivery exhausted its claims. A 400 can close a probe while ending its delivery.

1. OPEN blocks claims including newly published work. Budgets and availability timestamps remain untouched, but deadlines continue to run. Late results from earlier requests may settle their deliveries without moving the circuit or its monotonic cooldown.
2. Cooldown **and** complete drain of older endpoint futures permit selection. With no eligible row, no slot or claim is reserved. Successful submission and pending insertion switch the endpoint to HALF_OPEN before another selection. Only one real delivery probes.
3. A committed responsive probe closes the circuit. A qualifying failure increments the count and reopens. A neutral result, worker exception or rejected stale probe reopens for a full cooldown without incrementing. A sweep cannot resolve a probe. An uncertain database settlement stops the scheduler before health updates. Restart forgets all circuit state.

## Receiver commit and ambiguous outcomes

[The sender](app/signing.py) signs ASCII `v1.{unix_seconds}.{canonical_path}.{endpoint_uuid}.{delivery_uuid}.` followed by the unchanged bytes, using the tenant's HMAC-SHA256 key. [The receiver](receiver/app.py) validates the raw path without query, single required headers, canonical IDs, timestamp within 300 seconds and digest before counting an arrival.

One transaction records the verified arrival and, in the isolated lab, decides a fault against the receiver database clock. An outage 503 ends processing here. A second transaction inserts the unique [inbox key](sql/receiver.sql) `(endpoint_id, delivery_id)` and increments the endpoint's business count only on a new insert. Rollback undoes both. A duplicate can acknowledge the earlier commit without another mutation.

The lab can hold a reply at a gate after commit, delay headers or withhold the first response beyond the read timeout. Sleeps hold no database connection. Only disposable fixtures enable these SQL controls. The ordinary receiver has no fault administration route. If the dispatcher dies after commit, the retry uses the same identity. With a spent budget the sender may instead record dead despite a committed effect. Deduplication depends on retained inbox keys and covers only this transactional mutation.

## Defaults for the local service

| Setting | Value |
|---|---|
| Workers / tenant / endpoint concurrency | 8 / 4 / 2 |
| Scheduling / circuit enabled / threshold / cooldown | FIFO / false / 5 / 30 s |
| Lease / claims / start horizon | 30 s / 5 / 600 s |
| Retry base / cap / scheduler poll | 1 s / 60 s / 0.1 s |
| Tenant refill / burst / backlog / endpoint count | 10 events/s / 20 / 500 deliveries / 8 |
| Global backlog | 2,000 deliveries |

[Settings](app/settings.py) control process defaults. Tenant quotas are persisted at bootstrap. Editing the fixture cannot update installed tenants. The [experiment settings](experiments/README.md) deliberately vary these controls.
