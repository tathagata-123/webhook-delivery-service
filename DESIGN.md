# Delivery guarantees and failure handling

The sender commits work in PostgreSQL. One scheduler owns queue transitions and tracks active HTTP calls in memory. The receiver commits its effects in a separate database. No transaction spans all three, so a missing acknowledgement leaves the sender uncertain whether a request took effect.

## Event admission

[FastAPI](app/api.py) maps each bearer token to a tenant in a fixed roster. It admits 16 concurrent requests, limits UTF-8 JSON bodies to 65,536 bytes and allows five seconds to read them. Database calls run in worker threads with a four-connection pool. Saturation, pool timeouts and lock timeouts can return 503 before the backlog check. The receiver has its own four-connection pool and admits 32 requests.

[Endpoint creation and publication](app/intake.py) lock the single `admission_guard` row in a separate `SELECT … FOR UPDATE` statement. Under READ COMMITTED, the next statement sees the previous holder’s commit. A publication sees either all or none of a concurrent endpoint registration. Two publishers cannot both reserve the last slot. This serializes admissions across tenants. The scheduler can still finish work during a count, so admission can conservatively reject an event just as space becomes free.

### Routing and idempotency

- An endpoint URL must be `http://receiver:9000/hooks/<tenant-uuid>/<slug>` with the authenticated tenant’s canonical UUID and a slug matching `[a-z][a-z0-9_]{0,31}`. A duplicate URL returns 409 before the endpoint limit is checked. Creation commits the URL and its immutable subscriptions together.
- An endpoint subscribes to 1–16 distinct types or a lone `*`. Event types contain 1–64 characters matching `[a-z]+(?:_[a-z]+)*`. An exact or wildcard match creates one delivery for that endpoint.
- An idempotency key contains 1–128 visible ASCII characters. After validating that the body is a JSON object, the sender checks the tenant/key pair before routing or quotas. Matching bytes return the same event ID, acceptance timestamp and deliveries ordered by endpoint ID. Different bytes under an accepted key return 409. Later subscriptions cannot expand a receipt.
- For a new key, no matching endpoint returns 422 and leaves the key free. If the commit acknowledgement is lost, resubmitting the same key and bytes resolves the uncertainty.

### Backlog and rate limits

Admission reserves backlog capacity **per destination** and spends one rate token **per event**. The tenant and global counts include leased deliveries and all ready deliveries, including delayed retries. At database time after locking, the tenant bucket accrues elapsed seconds × refill rate up to its burst limit. Negative elapsed time contributes zero and the refill timestamp never moves backwards.

The event, every delivery and the debit commit together. A failure on the second delivery or after the debit rolls back the transaction. [Database constraints](sql/sender.sql) enforce tenant-scoped references, unique keys and unique event destinations. Partial indexes support selection, counts and lease sweeps.

Each status query uses one statement for a consistent snapshot. The latest attempt may lack an HTTP status. Its observed outcome can differ from the delivery’s final decision, for example when a 503 exhausts the claim budget.

## Queue ownership and lease boundaries

[The scheduler](app/dispatcher.py) holds advisory lock `846237190214` on a dedicated autocommit session. A second scheduler fails startup. The API inserts work, the scheduler alone updates existing deliveries and attempts, and HTTP workers never access SQL. The API and scheduler share a runtime role, so this division depends on cooperating writers.

**Keep conflicting writes, locking reads and schema maintenance offline.** A conditional update can check a live lease, wait behind a locking reader and then update an unchanged row after expiry without retesting its predicate. The advisory lock coordinates schedulers only. Lease checks apply at the write, before commit.

| [Queue transition](app/queue_store.py) | Predicate and atomic changes |
|---|---|
| Ready → leased | Choose the oldest eligible `(available_at, id)`. At fresh database time recheck state, due time, start deadline and claim budget. Increment the claim number, set the lease and insert the matching open attempt. |
| Leased → succeeded, ready or dead | Match ID, leased state and claim number. Require `lease_until > clock_timestamp()`. Close exactly one open attempt with the observed outcome and status. |
| Expired lease → ready or dead | Recheck the complementary boundary, including equality. Close the attempt as `lease_expired` and apply the retry policy. |
| Overdue or exhausted ready → dead | Recheck the deadline or claim limit without creating an attempt. A sweep checks up to 100 candidates by default, even at full worker capacity. |

A failed predicate leaves history unchanged. A missing attempt insert or closure rolls back the delivery change. Claim numbers only increase, so a stale completion cannot settle a newer claim. Terminal states are final.

### Submission and shutdown

A worker may send only after the claim commits. A crash before submission can consume a claim without making a call. An uncertain commit stops scheduling before submission.

A thread pool can enqueue work before `submit` raises. Each worker therefore waits for the scheduler to register its future and any circuit probe. On submission failure the scheduler cancels permission to send, stops claiming, drains pending workers and leaves the lease for recovery.

SIGTERM and SIGINT only set a main-thread flag. The scheduler checks it between bounded waits and drains registered work while the session is healthy. A fatal database error stops further writes and health decisions. The process waits for outstanding workers without reconnecting.

**Wait for the old process and its workers to exit before starting a replacement.** Session loss can release the lock earlier. A replacement can serve unrelated work while inherited leases expire. It cannot cancel requests already sent.

## Scheduling and concurrency

Each iteration observes completed futures in pending-map order, settles and removes them, sweeps expired rows and fills free slots. Before each claim the scheduler excludes saturated tenants, saturated or circuit-blocked endpoints and active delivery IDs.

- **FIFO** selects the oldest eligible delivery across tenants.
- **Fair scheduling** scans sorted tenant UUIDs after the last successful tenant, wrapping once. It skips ineligible tenants and grants one oldest eligible claim per turn. An empty search preserves the cursor. Restart resets it. Rotation shares new starts without preempting calls or guaranteeing delivery order.
- **Concurrency caps** count futures until removal, including completed results awaiting observation. A sweep can return a delivery to ready while its call still occupies a worker and both caps. The active-ID check prevents local overlap even with spare capacity. Inherited leases have no local future.

Caps isolate slow destinations but can leave workers idle. Fair rotation cannot free occupied slots, and a slow 204 alone cannot open a circuit.

## Retry policy and endpoint health

[Each worker](app/worker.py) makes one synchronous HTTPX request and closes the unread response. The connection limit matches the worker count. Transport retries, redirects, environment proxies and cookie reuse are disabled. Connect, read, write and pool timeouts are 2, 5, 5 and 1 seconds. They impose no overall wall-clock bound.

| Observation | [Delivery decision](app/policy.py) | Endpoint evidence |
|---|---|---|
| 2xx | Succeed | Responsive |
| 3xx and 4xx except 408 and 429 | Dead | Responsive |
| 408, 429, 5xx, connection failure, interruption, remote protocol error or connect/read/write timeout | Consider retry | Failure |
| HTTP pool timeout | Consider retry | Neutral |
| Invalid or nonfinal status | Dead | Neutral |
| Lease expiry | Consider retry | No health update |

A retry requires remaining claims and time before the original start deadline. The delay is uniform from zero through `min(cap, base × 2^(claim_number − 1))`. A retry due at or beyond the deadline ends the delivery. A live lease can still settle successfully after the start deadline. The sender ignores remote retry hints. Local admission can return `Retry-After`.

[The optional circuit breaker](app/circuit_breaker.py) keeps per-endpoint state in scheduler memory. Restart clears it.

1. **CLOSED** counts committed qualifying failures until the threshold. Responsive results clear the count and neutral results leave it unchanged. A final 503 counts even if the delivery exhausted its claims.
2. **OPEN** blocks new claims while deadlines continue to run. Older requests may settle without changing the circuit or its monotonic cooldown. Once the cooldown ends and all older futures drain, the next eligible delivery can probe. An idle endpoint reserves no slot.
3. **HALF_OPEN** begins when the scheduler registers that one probe. A committed responsive result closes the circuit, even a 400 that ends the delivery. A qualifying failure increments the count and reopens it. A neutral result, worker exception or stale probe restarts the cooldown without incrementing. A sweep cannot resolve a probe. Uncertain settlement stops the scheduler before health updates.

## Receiver transactions

[The sender](app/signing.py) signs ASCII `v1.{unix_seconds}.{canonical_path}.{endpoint_uuid}.{delivery_uuid}.` followed by the original bytes using the tenant’s HMAC-SHA256 key. [The receiver](receiver/app.py) checks the raw path, absence of a query, one copy of each required header, canonical IDs, a timestamp within 300 seconds and the digest.

1. Record the verified arrival. In isolated experiments the receiver also uses its database clock to decide whether an outage applies. An outage returns 503 before business processing.
2. Insert the unique [inbox key](sql/receiver.sql) `(endpoint_id, delivery_id)` and increment the endpoint’s business count only for a new key. Both changes commit or roll back together. A duplicate can acknowledge the prior commit without another mutation.

A crash or lost reply after commit can cause a repeat arrival. With no claims left, the sender may report `dead` despite a committed effect. Deduplication protects only this local mutation and depends on retaining inbox keys.

The lab can delay headers or hold the first reply after commit without occupying a database connection. Only disposable fixtures enable fault controls through SQL. The receiver exposes no fault administration route.

## Local defaults

| Setting | Value |
|---|---|
| Workers / tenant / endpoint concurrency | 8 / 4 / 2 |
| Scheduling / circuit enabled / threshold / cooldown | FIFO / false / 5 / 30 s |
| Lease / claims / start horizon | 30 s / 5 / 600 s |
| Retry base / cap / scheduler poll | 1 s / 60 s / 0.1 s |
| Tenant refill / burst / backlog / endpoint count | 10 events/s / 20 / 500 deliveries / 8 |
| Global backlog | 2,000 deliveries |

[Settings](app/settings.py) define process defaults. Bootstrap persists tenant quotas, so editing the fixture leaves installed tenants unchanged. The [experiments](experiments/README.md) use separate databases and settings.
