# Delivery guarantees and failure handling

The sender commits work in PostgreSQL. One scheduler owns queue transitions and tracks active HTTP calls in memory. The receiver commits its effects in a separate database. No transaction spans all three, so a missing acknowledgement leaves the sender uncertain whether a request took effect.

## Event admission

[FastAPI](app/api.py) maps each bearer token to a tenant in a fixed roster. It admits 16 concurrent requests, limits UTF-8 JSON bodies to 65,536 bytes and allows five seconds to read them. Database calls run in worker threads with a four-connection pool. Saturation, pool timeouts and lock timeouts can return 503 before the backlog check. For a multi-tenant configuration, one authenticated writer tenant can occupy at most 15 requests while reading bodies or awaiting results and three database connections while writing. The second gate waits asynchronously for up to the pool timeout before entering the thread pool. Both limits leave one slot free where possible and return 503 `tenant_saturated` on overflow or timeout. This is per process. It cannot reserve a slot when the configured capacity is one or guarantee access against multiple tenants. The receiver has its own four-connection pool and admits 32 requests.

[Endpoint creation and publication](app/intake.py) first lock the authenticated tenant by ID in a separate `SELECT … FOR UPDATE`. Under READ COMMITTED, subsequent statements see the previous holder’s commit, including new keys, subscriptions and quota changes. Two same-tenant registrations cannot both take the last endpoint slot. A publication sees either all or none of a concurrent registration. Both operations check that the singleton guard exists with a plain read. Registration never reserves global capacity.

### Routing and idempotency

- An endpoint URL must be `http://receiver:9000/hooks/<tenant-uuid>/<slug>` with the authenticated tenant’s canonical UUID and a slug matching `[a-z][a-z0-9_]{0,31}`. A duplicate URL returns 409 before the endpoint limit is checked. Creation commits the URL and its immutable subscriptions together.
- An endpoint subscribes to 1–16 distinct types or a lone `*`. Event types contain 1–64 characters matching `[a-z]+(?:_[a-z]+)*`. An exact or wildcard match creates one delivery for that endpoint.
- An idempotency key contains 1–128 visible ASCII characters. After validating that the body is a JSON object, the sender checks the tenant/key pair before routing or quotas. Matching bytes return the same event ID, acceptance timestamp and deliveries ordered by endpoint ID. Different bytes under an accepted key return 409. Later subscriptions cannot expand a receipt.
- For a new key, no matching endpoint returns 422 and leaves the key free. If the commit acknowledgement is lost, resubmitting the same key and bytes resolves the uncertainty.

### Backlog and rate limits

Admission reserves backlog capacity **per destination** and spends one rate token **per event**. The tenant and global counts include leased deliveries and all ready deliveries, including delayed retries. At database time after locking, the tenant bucket accrues elapsed seconds × refill rate up to its burst limit. Negative elapsed time contributes zero and the refill timestamp never moves backwards. If the clock moves behind the last refill, the rate-limit retry delay includes the time until refilling resumes.

At every commit, `tenants.outstanding` equals the number of that tenant's ready and leased deliveries. The singleton `admission_guard.outstanding` equals the sum across tenants. [Both columns](sql/sender.sql) start at zero and disallow nulls and negative values. Admission reads counters without counting delivery rows.

1. Recover an existing receipt or reject conflicting bytes first. For a new event find the N matching destinations. Check tenant backlog (429), global backlog (503), then rate (429). The earlier unlocked guard reading preserves this error order. It can conservatively reject an event just as another tenant frees space.
2. Under the tenant lock insert the event and all N deliveries. Verify the number inserted. Debit one token, advance the refill time and add N to the tenant count together. Read the ordered receipt.
3. As the final statement, update the guard only where `singleton AND outstanding + N <= global_cap`, adding N and returning the database time after any wait. If this is already at or beyond the delivery deadline, reject with 503 `admission_expired` and roll back all writes. Time spent committing and returning the response can still consume the remaining lifetime. PostgreSQL rechecks the condition on the latest row after a wait. If another tenant took the last slots, no row returns. The 503 rolls back the key, fan-out, debit and tenant count. Return 202 only after commit. A lost acknowledgement is resolved by the original key and bytes.

The counter lock order is **one tenant, then global**. A scheduler finishing a delivery can hold the existing delivery and attempt while waiting for that tenant. A publisher inserts new IDs and reads existing receipts without locking their deliveries or attempts, so it never waits for the scheduler's existing row while holding the tenant. Neither writer takes another tenant after locking the guard. This prevents a cycle between these writers. Registration and duplicate recovery can finish while the guard is locked. A hot tenant still queues behind its own row. Each successful reservation and release still holds the global row through commit, so commit latency and the four-connection pool can limit gains. The [admission lab](experiments/README.md#concurrent-admission) measures this separately from dispatch.

Each status query uses one statement for a consistent snapshot. The latest attempt may lack an HTTP status. Its observed outcome can differ from the delivery’s final decision, for example when a 503 exhausts the claim budget.

### Offline verification

For V3 data, follow the [offline upgrade](README.md#upgrade-an-existing-v3-project). With writers stopped, [the SQL script](sql/upgrade_v4.sql) locks the tables, adds both counters, groups all existing ready and leased rows, updates the singleton and grants the counter writes. A missing guard or count mismatch aborts the transaction, including the schema changes. Existing tokens, receipts, histories, deadlines and leases stay in place. Only the counter joins the runtime role's existing tenant update rights on `token_balance` and `last_refill`.

This independent check reads a single statement snapshot. Expect a row per tenant with equal stored and actual counts and the same global total in both final columns. A missing guard leaves the stored total null. Run this check offline or for diagnosis since it scans the backlog.

```sql
WITH counts AS (
    SELECT t.name, t.outstanding AS stored, count(d.id) AS actual
    FROM tenants t LEFT JOIN deliveries d
      ON d.tenant_id = t.id AND d.state IN ('ready', 'leased')
    GROUP BY t.id
)
SELECT name, stored, actual,
       (SELECT outstanding FROM admission_guard WHERE singleton) AS global_stored,
       sum(actual) OVER () AS global_actual
FROM counts ORDER BY name;
```

## Queue ownership and lease boundaries

[The scheduler](app/dispatcher.py) holds advisory lock `846237190214` on a dedicated autocommit session. The API inserts work, the scheduler alone updates existing deliveries and attempts, and HTTP workers never access SQL. The API and scheduler share a runtime role, so this division depends on cooperating writers.

### Election and takeover

[Compose](compose.yaml) scales the same dispatcher to two processes. Each opens its own session. The service and HTTP lab pass their loaded signing keys to `open_scheduler`. Each process checks for exactly one valid key per configured tenant ID and verifies the database roster before election. A waiting standby checks the database again on promotion. A mismatch closes the session before the first claim. The fixed roster is an offline deployment setting. The receiver checks public IDs when supplied. Matching IDs alone cannot establish that separately mounted secrets have equal values. Direct callers can omit `stop` for a single attempt that raises `SchedulerError` on contention.

1. Try `pg_try_advisory_lock`. A busy session logs `scheduler_waiting` once and retries after the configured poll interval clamped to 10–100 ms. SIGINT or SIGTERM ends the wait and closes the session. Database errors propagate.
2. On success, log `scheduler_promoted` with the backend PID and stop polling. Reacquiring a session lock would stack acquisitions. Only the winner constructs a dispatcher, worker pool and HTTP client. Its fair cursor and circuit map start empty.
3. A normal shutdown releases the lock after drain. After a crash or connection loss, promotion depends on PostgreSQL detecting the disconnect and releasing the lock. The new session uses the existing delivery and attempt rows without changing their leases. It never adopts another process's futures.

This is a standby for a single database. There is no election timeout that can displace a live session, no PostgreSQL failover and no supervisor to replenish lost processes. After a loss, restore two replicas as shown in the [startup instructions](README.md#automatic-dispatcher-failover). The [disposable lab](experiments/README.md#automatic-dispatcher-failover) separates acquisition time from recovery of the leased delivery.

The API checks `pg_locks` for the granted exclusive advisory lock in its own database at `GET /dispatcherz`. This read cannot elect an API connection. It measures ownership only.

**Keep conflicting writes, locking reads and schema maintenance offline.** A conditional update can check a live lease, wait behind a locking reader and then update an unchanged row after expiry without retesting its predicate. The advisory lock coordinates schedulers only. Lease checks apply at the write, before commit.

| [Queue transition](app/queue_store.py) | Predicate and atomic changes |
|---|---|
| Ready → leased | Choose the oldest eligible `(available_at, id)` within the scheduling priority and turn. At fresh database time recheck state, due time, start deadline and claim budget. Increment the claim number, set the lease and insert the matching open attempt. |
| Leased → succeeded, ready or dead | Match ID, leased state and claim number. Require `lease_until > clock_timestamp()`. Close exactly one open attempt with the observed outcome and status. |
| Expired lease → ready or dead | Recheck the complementary boundary, including equality. Close the attempt as `lease_expired` and apply the retry policy. |
| Overdue or exhausted ready → dead | Recheck the deadline or claim limit without creating an attempt. A sweep checks up to 100 candidates by default, even at full worker capacity. |

A failed predicate leaves history unchanged. A missing attempt insert or closure rolls back the delivery change. Claim numbers only increase, so a stale completion cannot settle a newer claim. Terminal states are final.

**Release and contention.** A successful conditional delivery update returns its tenant. For success or death the scheduler decrements both positive counters once in that transaction, after closing the matching attempt if leased. Ready expiry uses its own transaction. Missing or empty counters abort all these writes. Claims, inherited leases, retries, stale results and unsuccessful sweeps change neither count.

The scheduler's lock timeout is 50 ms per lock. A timeout on a counter update triggers rollback. Only a confirmed rollback permits retry on the same session. Each retry rechecks state and expiry at live database time. A busy counter emits `counter_blocked` or `expiry_blocked` separately from stale results. Multiple lock waits and commit time can add up.

For a **live HTTP result**, keep the completed future charged, cache the original result and retry decision and service newly completed peers first on the next pass. A retry issues SQL only. After lease expiry a stale HTTP result cannot close the attempt. During orderly shutdown the scheduler makes at most two tries per remaining result, then leaves any unresolved lease to expire. A result without a committed transition contributes no endpoint health evidence. An unresolved circuit probe restarts cooldown as inconclusive.

For an **expired lease**, retain the terminal decision by delivery ID and claim number across sweeps. Drawing jitter again could turn a deadline failure into an immediate retry. On promotion the new owner recovers from committed rows alone. Ready expiry rechecks the deadline and attempt budget. The sweep rotates past a blocked row and yields after about 50 ms of processing, checked between transactions. The initial search and individual transactions can take longer. The `ready_deadline` and `ready_budget` partial indexes cover the ready branches alongside `expired_leases`. They cost storage and extra writes on state changes.

If the wall clock regresses behind the start of an attempt, record `clock_regression` and floor the decision time and recorded finish at the claim time. The live and expired write predicates continue to use the real database clock. The application cannot compensate for arbitrarily large wall-clock adjustments.

An unconfirmed rollback, session loss or uncertain commit propagates and stops the scheduler before circuit updates or further SQL. This path uses the same failover rules as a failed claim. [Contention tests](tests/test_queue.py) observe successive PostgreSQL transaction IDs on the same backend. [Probe tests](tests/test_dispatcher.py) also terminate the waiting session and lose a commit acknowledgement.

### Submission and shutdown

A worker may send only after the claim commits. If shutdown is observed between commit and submission, leave the numbered lease and open attempt in place. A crash in this gap also consumes a claim without making a call. A later sweep applies the normal expiry, budget, jitter and deadline rules. An uncertain claim commit stops scheduling before submission.

A thread pool can enqueue work before `submit` raises. Each worker therefore waits for the scheduler to register its future and any circuit probe. On submission failure the scheduler cancels permission to send, stops claiming, drains pending workers and leaves the lease for recovery.

SIGTERM and SIGINT only set a main-thread flag. The scheduler checks it between bounded waits and drains registered work while the session is healthy. On a fatal session error or an uncertain commit the scheduler stops scheduling and propagates the failure. Each observed future leaves the pending map even if settlement fails. The process first closes the lock-owning session so a standby can proceed. It then drains the remaining workers once, discarding their results without SQL, circuit decisions or reconnection. Only a fresh process may compete again.

The lock serializes scheduler writes. Losing a session cannot cancel a request already sent or revoke a completed claim commit. An old HTTP operation may still be running when its lease expires and the successor retries. Claim numbers fence stale settlements in PostgreSQL. The retained receiver inbox separately protects the local business effect. Neither provides exactly-once delivery to external systems.

## Scheduling and concurrency

Each iteration observes fresh completions before retrying deferred settlements, then sweeps even at capacity. Before filling slots the scheduler reads just the delivery ID, claim number, tenant and endpoint for leases with `lease_until > clock_timestamp()`. It overlays all local pending attempts on this map keyed by `(delivery ID, claim number)`. A local future and its lease count once. Even a completed future stays charged until observation.

Only the lock owner can add leases. One read per fill therefore suffices. After each submission add the new attempt locally before considering another slot. A lease that expires during the fill may conservatively reserve its slot until the next iteration. Both policies use this same map for worker capacity, saturated tenants, endpoint caps, circuit drain and active delivery IDs.

- **FIFO** selects the oldest eligible delivery across tenants.
- **Fair scheduling** gives each eligible tenant one start in UUID order. Rotation shares new starts without preempting calls or guaranteeing delivery order.
- **Concurrency caps** cover logical reservations. A sweep can return a delivery to ready while its local call still occupies a worker and both caps. Excluding active IDs prevents overlapping local attempts even with spare capacity. For an inherited call only the live lease is visible. With two workers and endpoint cap one, an inherited Alpha lease leaves one slot for Beta while blocking the same Alpha endpoint.

Caps isolate slow destinations but can leave workers idle. Fair rotation cannot free occupied slots, and a slow 204 alone cannot open a circuit.

### Active tenant selection

V4 built a rotated list of the configured tenants and ran a separate `claim_one` transaction for each tenant probed. V5 keeps the same ring but lets PostgreSQL skip the gaps. For each free slot, [the dispatcher](app/dispatcher.py) partitions the fixed roster by the current limits. [The claim transaction](app/queue_store.py) takes each distinct priority in order.

1. Filter ready deliveries to that priority's allowed tenant UUIDs. Require `available_at <= statement_timestamp()`, `deadline > statement_timestamp()` and remaining claims. The stable bound lets the index skip future rows. Rows becoming due during the scan can wait until the next poll. Exclude blocked endpoints and every active delivery ID before `LIMIT 1`. A blocked oldest delivery leaves a sibling eligible. The admission counters include delayed and leased rows and cannot answer this question.
2. With a cursor search `tenant_id > last_tenant` in ascending `(tenant_id, available_at, id)` order. If empty, search `tenant_id <= last_tenant` in the same order. Equality lets a lone tenant repeat. On promotion the cursor is empty, so use one search across the allowed roster. The overdue exception below changes only the ordering within a tenant.
3. Relax priority only after exhausting both ranges. At most two candidate SELECTs run per distinct pass, including misses. The four passes below therefore cost at most eight, or four without a cursor. Static fair limits have one pass. On stable inputs the first matching UUID and its oldest eligible row are exactly the result of probing tenants in rotation.
4. Recheck the selected row at fresh database time in the lease update and insert its attempt in the same transaction. Advance the cursor and age counters only on return from a confirmed commit. A failed recheck ends the fill. An empty poll leaves the cursor intact. READ COMMITTED statements can see different arrivals or due times, so the next iteration starts again at the highest priority.

Stop checks run between probes. Each fill refreshes reservations and each opportunity reconsiders caps, the circuit clock and database eligibility. Bounded sweeps continue at capacity. Idle polling discovers due retries, expired reservations and cooled endpoints without an incoming event or a synchronized active list.

The existing partial `ready_tenant` index has the ordinary sort order. PostgreSQL may still filter many rows for time, caps and exclusions, or choose a scan and sort. The overdue sibling preference adds a sort key when needed. Building and sending UUID lists still scales with the roster (up to 128) and occupancy. The statement bound gives no constant-time guarantee. See the [plan and workload checks](experiments/README.md#active-tenant-scheduling).

### Dynamic capacity borrowing

`WORKERS`, `TENANT_CONCURRENCY` and `ENDPOINT_CONCURRENCY` stay hard ceilings. Optional `TENANT_SOFT_CONCURRENCY` and `ENDPOINT_SOFT_CONCURRENCY` default independently to their hard values. Each must be a positive integer no greater than its hard value. FIFO rejects a lower soft limit. With both limits equal to hard, fair selection reduces to the original single scan.

For each free slot, recount the combined reservations above. Always exclude hard-saturated tenants and endpoints, active delivery IDs and endpoints blocked by cooldown, drain or a pending probe. The remaining fair rotation starts after the last committed claim. A limit admits occupancy **strictly below** its value.

| Pass | Tenant limit | Endpoint limit |
|---|---|---|
| 1 | Soft | Soft |
| 2 | Soft | Hard |
| 3 | Hard | Soft |
| 4 | Hard | Hard |

Search the ring before relaxing a limit. The first two passes give a returning tenant priority even if its endpoint is borrowing. The third favors an under-soft sibling even when its tenant is borrowing. The last uses spare capacity wherever hard limits allow. Passes 3 and 4 need only the additional tenants admitted by relaxing the tenant limit. Passes 2 and 4 need only tenants with a newly permitted endpoint. Skip empty groups. On a committed claim, advance the cursor, register the call and restart at pass 1. Borrowing needs no persistent state or preemption.

**Tenant progress.** Strict priority alone can starve Alpha. With two workers and soft limits of one, Alpha's slow call can stay active while Beta repeatedly completes, falls below soft and takes the next slot ahead of Alpha's healthy sibling. To break this cycle the dispatcher remembers the number of committed starts and each tenant's last start number. After W other starts (one pool's worth), give the tenant its normal place in pass 1 even if at soft. On that turn, try under-soft endpoints first, then all hard-eligible endpoints before moving on. This exception still honors every hard exclusion. No additional work is reserved. Idle time and failed searches do not advance the counters. A new owner starts fresh.

For an overdue tenant, pass 1 admits its hard-eligible endpoints at or above soft and ranks them last. SQL orders by tenant first, then a Boolean indicating membership in that endpoint list (false first), then due time and ID. Sorting the Boolean before the tenant would let a later tenant take this turn. The overdue tenant needs no second pass.

With a fixed roster of N tenants, a continuously visible, due, hard-eligible tenant can be bypassed by at most W + N − 1 committed starts in one scheduler session. After W misses it qualifies in the first pass. A tenant with no reservations already qualifies there. Each subsequent winner before it moves the cursor closer, so at most N − 1 others can precede it. This assumes slots keep opening, work remains eligible through the claim transaction and scheduling continues. Counting from the last start also covers periods without demand, so a tenant can qualify sooner.

**Sibling progress.** A tenant's turn goes to its oldest eligible delivery among the preferred endpoints. In the two-worker example the waiting healthy sibling gets Alpha's next turn even with the slow call held. Once the slow call releases, both siblings can be below soft and age order applies again. An endpoint already at soft can keep losing to other under-soft siblings. There is no separate endpoint rotation, fixed share, reserved slot or wall-clock guarantee. Stalled I/O, deadlines and circuit pauses can prevent progress. The [held-future tests](tests/test_borrowing.py) also exercise eight workers and gradual reclamation.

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
2. **OPEN** blocks new claims while deadlines continue to run. Older requests may settle without changing the circuit or its monotonic cooldown. Once the cooldown ends, older local futures have drained and inherited leases for that endpoint have expired, the next eligible delivery can probe. An idle endpoint reserves no slot.
3. **HALF_OPEN** begins when the scheduler registers that one probe. A committed responsive result closes the circuit, even a 400 that ends the delivery. A qualifying failure increments the count and reopens it. A neutral result, worker exception or stale probe restarts the cooldown without incrementing. A sweep cannot resolve a probe. Uncertain settlement stops the scheduler before health updates.

## Receiver transactions

[The sender](app/signing.py) signs ASCII `v1.{unix_seconds}.{canonical_path}.{endpoint_uuid}.{delivery_uuid}.` followed by the original bytes using the tenant’s HMAC-SHA256 key. [The receiver](receiver/app.py) checks the raw path, absence of a query, one copy of each required header, canonical IDs, a timestamp within 300 seconds and the digest.

1. Record the verified arrival. In isolated experiments the receiver also uses its database clock to decide whether an outage applies. An outage returns 503 before business processing.
2. Insert the unique [inbox key](sql/receiver.sql) `(endpoint_id, delivery_id)` and increment the endpoint’s business count only for a new key. Both changes commit or roll back together. A duplicate can acknowledge the prior commit without another mutation.

A crash or lost reply after commit can cause a repeat arrival. With no claims left, the sender may report `dead` despite a committed effect. Deduplication protects only this local mutation and depends on retaining inbox keys.

The lab can delay headers or hold the first reply after commit without occupying a database connection. Only disposable fixtures enable fault controls through SQL. The receiver exposes no fault administration route.

## Telemetry

Each process timestamps JSON events and enqueues them without waiting for stdout. A single background thread drains at most 4,096 queued records in order. If the queue fills or a write fails, the next successful report can include `dropped_before`. A crash or abrupt shutdown may lose the tail. The event log is best effort. Delivery and attempt rows remain authoritative. New and duplicate receipt events are queued after the transaction exits.

## Local defaults

| Setting | Value |
|---|---|
| Workers / tenant / endpoint concurrency | 8 / 4 / 2 |
| Tenant / endpoint soft concurrency | Unset, follows each hard limit |
| Scheduling / circuit enabled / threshold / cooldown | FIFO / false / 5 / 30 s |
| Lease / claims / start horizon | 30 s / 5 / 600 s |
| Retry base / cap / scheduler poll | 1 s / 60 s / 0.1 s |
| Tenant refill / burst / backlog / endpoint count | 10 events/s / 20 / 500 deliveries / 8 |
| Global backlog | 2,000 deliveries |

[Settings](app/settings.py) define process defaults. Bootstrap persists tenant quotas, so editing the fixture leaves installed tenants unchanged. The [experiments](experiments/README.md) use separate databases and settings.
