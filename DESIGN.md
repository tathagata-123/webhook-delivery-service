# Receipt and delivery lifecycle — Phases 1 and 2

## Intake transaction

The API authenticates from the fixed tenant roster, validates bounded raw input, then calls synchronous database functions on a worker thread. Database calls never block the event loop. A small ASGI middleware rejects excess requests without waiting; it releases its slot even on errors. Swagger and health are public; all tenant routes require credentials.

`publish()` uses a pooled autocommit connection and **one explicit transaction**:

1. `SELECT singleton FROM admission_guard FOR UPDATE` is the first statement, by itself.
2. In the next statement, resolve `(tenant_id, idempotency_key)`. Equal bytes return the original receipt; different bytes return 409. The hash is stored for later use but is not used as a substitute for byte equality.
3. Read registered endpoints once, ordered by alias/UUID. Reject an empty set.
4. Count ready and leased deliveries globally and for the tenant. Check `used + fanout` against both caps.
5. Read database clock time after obtaining the guard. Refill with `min(burst, balance + rate * max(0, now - last_refill))`; advance last_refill to `max(now, last_refill)`. PostgreSQL numeric preserves fractional tokens.
6. Insert the immutable event, insert one delivery per frozen endpoint, and debit exactly one token. Read the immutable receipt within the same transaction.
7. Commit, return the pooled connection, then return 202. Any exception rolls back everything, including token/refill state.

READ COMMITTED matters: a guard waiter must acquire a new statement snapshot **after** the prior holder commits. Combining locking and admission checks into one SQL statement can use a stale snapshot. Guard serialization makes count-based admission correct without counters. Every future path increasing outstanding work, including manual replay, must use this same guard protocol. The global guard is intentionally a throughput bottleneck suitable for this project's first phase; benchmark before redesigning it.

Registration also uses one explicit transaction: guard, existing binding lookup, tenant endpoint count/cap, insert, commit. A repeated binding is checked before the cap. No endpoint mutation/deactivation exists. The immutable event and endpoint triggers also reject direct SQL updates/deletes. Ordinary clients have no DB access; the local bootstrap DB owner is not a production privilege model.

Status operations each use one explicit read transaction and tenant predicates before accessing history. Their membership is immutable; future mutable status/history is a live view at READ COMMITTED, not a cross-statement historical snapshot. Independent keyset pagination bounds both audit lists. Readiness uses a small read transaction. Bootstrap creates schema and tenants atomically in an empty database.

## State and ownership

| Rows | Writer and rule |
| --- | --- |
| `admission_guard` | Bootstrap inserts the singleton; admission paths lock it; never remove it |
| `tenants` | Bootstrap seeds; intake updates the bucket under the guard |
| `endpoints` | Registration under guard; immutable afterward |
| `events` | Intake under guard; immutable raw bytes, hash, key and acceptance time |
| `deliveries` | Intake inserts ready/run 1/generation 0/claim count 0; scheduler claims, settles and expires |
| `attempts` | Scheduler inserts one open row per confirmed claim and closes only that generation |
| `replays` | Reserved schema and read API only; no replay writer in Phase 2 |

```text
new event -> ready -> leased -> succeeded
              |        |  |
              |        |  +-> dead (terminal result / exhausted run)
              |        +----> ready (retry / expired lease with remaining budget)
              +-------------> dead (deadline / claim budget exhausted)
```

Every claim increments lifetime `generation` and per-run `claim_count`. A committed claim is an attempt even if the process dies before HTTP begins. All Phase 2 deliveries stay in run 1. The existing schema preserves delivery identity and monotonic generations for a future replay implementation; Phase 2 does not mutate replay records or reopen dead rows.

Checks constrain state names, counters, outcome sizes and lease/terminal field consistency. A leased row alone has a non-null lease; terminal rows alone have a terminal timestamp. Composite foreign keys force each delivery's tenant to match both event and endpoint. Unique event keys and event/endpoint pairs prevent duplicate receipts and fan-out rows. UTC-aware `timestamptz` is used throughout.

## Index purpose

| Index | Purpose |
| --- | --- |
| Event unique `(tenant_id,idempotency_key)` | Idempotency lookup |
| Event unique `(tenant_id,id)` | Tenant-scoped status lookup and composite FK target |
| Endpoint unique `(tenant_id,alias)` / `(tenant_id,id)` | Alias registration and composite FK target |
| Delivery unique `(event_id,endpoint_id)` | Exactly one delivery per frozen destination |
| `ready_global (available_at,id) WHERE ready` | Oldest eligible global claim scan |
| `ready_tenant (tenant_id,available_at,id) WHERE ready` | Tenant ready lookup; no round-robin scheduling |
| `expired_leases (lease_until,id) WHERE leased` | Lease recovery scan |
| `ready_deadlines (deadline,id) WHERE ready` | Ready deadline expiry scan |
| `outstanding_tenant (tenant_id) WHERE ready/leased` | Admission backlog counts |
| `event_deliveries (tenant_id,event_id,endpoint_id)` | Receipt/status fan-out lookup |
| Attempt PK `(delivery_id,generation)` | Generation fencing identity and keyset history |
| Replay PK `(delivery_id,from_run)` | One replay per run and keyset audit |

## Scheduler ownership and connection lifetime

The API keeps its bounded connection pool. The dispatcher instead opens **one dedicated autocommit PostgreSQL session**, sets UTC/READ COMMITTED and finite connect/lock/statement timeouts, and acquires fixed session advisory lock `846237190214` with `pg_try_advisory_lock`. Failure clearly refuses a second dispatcher. Claims, settlement, recovery and startup inspection use that same session. There is no scheduler connection pool or reconnection path.

The session advisory lock lasts until that connection closes, across transaction commits and local waits. This is distinct from delivery row locks, which exist only inside short explicit transactions. No row lock or transaction spans HTTP or a sleep. Session loss stops claims and terminates this instance after observing its outstanding futures. A fresh instance must open a new session and reacquire the lock. The main process never releases the advisory lock while healthy workers are draining.

The one scheduler thread owns `future -> immutable Claim` accounting. Workers receive bytes, destination IDs/URL/secret reference, generation and run metadata, and return a small frozen Outcome. They do not access the database, acquire its pool, settle results or change scheduler state. A thread-safe sync HTTPX Client is shared until the executor has shut down. Its cookie jar is never merged into outgoing requests: standalone Requests prevent receiver-set cookies from crossing tenant boundaries.

Each scheduler iteration:

1. Collect completed futures, call `result()` to observe exceptions, and attempt fenced settlement. Remove a future only when it is done, including stale completions.
2. Run a sweep of at most 100 discovered expired leases or exhausted/overdue ready rows. This runs even if all worker slots are occupied.
3. During cold startup, check whether **any** leased row remains. Wait/reap until none remains before claiming even unrelated work. A bounded sweep may need multiple iterations.
4. Count tenant/endpoint usage from all remaining futures, including expired-but-running calls. For each free slot, query one eligible row with saturated tenants/endpoints and every locally active delivery ID excluded **before** `ORDER BY available_at,id LIMIT 1`.
5. Submit only that committed claim and add its future to the map. The map has at most W entries; no query batch is enqueued. A free executor thread alone is not permission to submit.
6. Wait up to 0.1 seconds using futures/Event waits (local monotonic time). Every next iteration checks DB state; no transaction remains open while waiting.

Submission failure stops further claims. Known outstanding futures are observed and settled; the confirmed claim without a returned future retains its lease for recovery, and the dispatcher exits. A claim function never returns before COMMIT completes, so an uncertain claim commit never causes a send. Unexpected worker exceptions are logged by exception type and delivery/generation only; no guessed settlement is written. A fatal DB error leaves uncertain claims to recovery, drains/observes workers and exits without reconnecting. Keyboard shutdown sets an Event; the scheduler stops accepting work and settles the remainder. Hard termination is covered by leases. HTTP phase timeouts do not bound total drain duration; Compose's 40-second grace can end in a hard kill.

## Claim transaction

`claim_one()` uses three readable statements in one transaction:

1. Join immutable event bytes and endpoint binding to one due ready delivery, with remaining claims and an open start deadline at DB `clock_timestamp()`. Apply local exclusions, order `(available_at,id)`, and `FOR UPDATE OF d SKIP LOCKED`.
2. Recheck state, due time, deadline and claim budget in an UPDATE. Increment generation and claim count, set leased and `lease_until = clock_timestamp() + lease_seconds`, and return the new ownership fields and DB claim time.
3. Insert the open attempt keyed `(delivery_id,generation)`, also unique by `(delivery_id,run,claim_number)`, then COMMIT.

Any insert failure rolls back the ownership change. No HTTP operation starts until commit acknowledgement. The start deadline is an admission deadline for claims; a just-committed claim may reach its HTTP thread slightly later. No whole-query result or unbounded executor backlog separates claiming from sending.

## Settlement and recovery transactions

Settlement first locks the delivery with `SELECT ... FOR UPDATE`, then checks leased state and the expected generation. While holding that row lock, it reads fresh DB time and computes the policy decision. The guarded UPDATE still requires **leased state, expected generation and `lease_until > clock_timestamp()` at the UPDATE**, not the earlier policy read. Only a successful update permits closing that generation's open attempt in the same transaction. A missing open attempt is an error that rolls back both writes. A stale result changes zero delivery rows and no attempts, including a newer generation's attempt.

`now()`/`CURRENT_TIMESTAMP` freeze at transaction start. They cannot fence leases. The integration test starts a finalizer before expiry, blocks its delivery row lock until after expiry, and verifies that even a 204 cannot settle. Equality belongs to expiry (`<=`); settlement is strictly `>`.

Sweep discovery runs in autocommit and is bounded. Each candidate then gets its own transaction: lock delivery first with SKIP LOCKED; recheck the current state and expiry under that lock; use the same policy and guarded update with `lease_until <= clock_timestamp()`; close only the current attempt as `lease_expired`. A candidate whose lease changed after discovery cannot be expired early. Ready rows whose deadline or budget has ended are marked dead under lock even when no worker can start them. The sweep never increments claim count or generation. Recovery may set ready with a future `available_at`, or dead under the same run budget. No admission guard is needed: these paths only preserve or decrease outstanding work.

A run deadline limits new claims. A live leased attempt may succeed after its run deadline until lease expiry. In particular, success is checked before retry-budget exhaustion; the fifth claim can succeed. An expired result is rejected even if it was a 2xx and even if no reaper has run yet.

Attempt `claimed_at`, `lease_until` and `finished_at` are database times. `started_at` remains NULL in Phase 2: the scheduler cannot durably attest the exact instant of HTTP start without a separate worker DB write, and a committed claim may never have sent. A successful outcome records bounded HTTP status/category; lease recovery means the send/effect is uncertain. Attempt history retains the observed category (e.g. `http_503`), while delivery `last_outcome` can explain why it ended (`attempt_limit`, `deadline`, `retry_deadline`). The API exposes this history through its existing tenant-scoped reads; no receipt field changes.

## Retry policy and HTTP contract

Default run budget is 5 claims and a ten-minute start horizon. For transient outcome on claim k, use full jitter uniformly in `[0, min(60, 1 * 2**(k-1))]` seconds. RNG is an input to the policy/queue/scheduler for deterministic tests. Retry-After is honored only on 429/503: a nonnegative integer delta or HTTP-date (the obsolete asctime form is interpreted as GMT) is a lower bound. Delta seconds are measured from DB settlement time, conservatively after receiving headers. Leading zeroes and very large deltas are handled without truncating to an earlier retry. Invalid/past hints cannot delay backward. Next due at or after the deadline becomes dead with `retry_deadline`; a valid hint is never shortened to squeeze inside the horizon.

| Outcome | Decision |
| --- | --- |
| 2xx | Succeeded while the lease fence holds |
| 408, 429, 5xx | Transient; policy-controlled retry |
| Timeouts, interrupted network, remote protocol failure | Transient; possible receiver effect |
| Redirects and other 4xx | Terminal; do not follow Location |
| Missing signing secret, invalid destination/local protocol, verified certificate error | Terminal known configuration problem |
| Unexpected exception | Visible type-only error; leave lease for recovery |

`make_client()` uses the synchronous HTTPX Client, connection/keepalive limits equal to W, connect/read/write/pool timeouts 2/5/5/1 seconds, transport retries 0, `follow_redirects=False`, `trust_env=False`, and TLS verification enabled. The worker sends one POST and closes the streaming response as soon as headers are available. It does not read the body. These phase/inactivity timeouts are **not a hard end-to-end call deadline**; a slowly progressing request can run beyond its lease and remains charged locally until it completes.

Sign the stored raw bytes without JSON reserialization. For integer Unix send timestamp T, canonical endpoint UUID E and stable delivery UUID D:

```text
message = ASCII("v1." + T + "." + E + "." + D + ".") || raw_payload
signature = lowercase_hex(HMAC-SHA256(destination_secret_utf8, message))
```

Headers are `Webhook-Version: v1`, `Webhook-Timestamp: T`, `Webhook-Endpoint-ID: E`, `Webhook-Delivery-ID: D`, `Webhook-Signature: signature`, and `Content-Type: application/json`. The signing helper uses standard-library `hmac`/`hashlib`; tests include a fixed independently computed OpenSSL digest. The worker takes a clock input for deterministic timestamp tests and recomputes the send timestamp on every attempt (same-second attempts may have equal timestamps). Delivery ID is stable across retries and reserved for future replay identity; no replay exists here. Endpoint secrets are provisioned per immutable destination; no secrets, payload dumps, response bodies or arbitrary exception messages are persisted or logged by the dispatcher.

A late 2xx means the receiver may have accepted the operation while the sender rejects the stale result. A dead row can mean permanent rejection, exhaustion before send, or an effect whose acknowledgement was lost. Lease expiry and dispatcher restart cannot cancel an HTTP operation already running at the receiver. Duplicate effects remain possible; later receiver deduplication must use stable delivery identity. Local caps apply to tracked futures in a live dispatcher, not to remote work continuing after a crash or connection loss. The startup barrier is a conservative lease handover, not proof that all remote effects have ended.

## Compatibility, verification and limits

No SQL migration is necessary: Phase 1 already supplied the required lease, generation, counters, deadline, attempt table and indexes. Do not rerun bootstrap against initialized data, reset volumes, modify existing endpoint bindings or rewrite old deadlines. Only the default horizon of newly accepted events changes from 86,400 to 600 seconds. The Compose project/image names stay `webhook-phase1` to retain existing data and configuration. Stored events/receipts, tenant auth, raw-body validation, admission guard and all Phase 1 tests are unchanged.

The database keeps fsync, synchronous_commit, full_page_writes, data checksums and persistent volumes. A 202 means its transaction committed. Tests use the separate test-db server and a per-run random disposable database. Queue tests use real PostgreSQL sessions, locks and injected transactional failures; scheduler tests combine real DB state with bounded slow fake calls. Unit tests cover deterministic policy/clock/signing and HTTP failures; a real loopback HTTP test and Compose fresh-event demonstration cover actual sockets and signature verification. The lost-COMMIT-acknowledgement test deliberately commits then raises, so it covers the uncertain outcome without dropping the live database network.

Deliberate limits: no manual replay, round-robin or multi-scheduler algorithm, independent receiver simulator, async delivery queue, framework, receiver-effect deduplication, retention or schema privilege redesign. Historical rows keep growing. External public HTTPS, real network partitions, OS process kills at every instruction and power loss are not exhaustively fault-injected. DNS/progress behavior and HTTP timeouts cannot guarantee a hard wall-clock completion bound. The only test-suite warning is the existing Starlette/AnyIO deprecated BlockingPortal alias; pinned dependencies are retained.

The lifecycle uses one small scheduler class and frozen records, direct SQL, one shared finish-under-lock helper for settlement/reaping, and one pure retry decision. The combined receipt/status/lifecycle module could be split if it grows; currently keeping its SQL together makes transaction ordering visible. Retry/HTTP defaults intentionally remain a small Settings record instead of a generic configuration or task framework.

Reference semantics: [PostgreSQL clock functions](https://www.postgresql.org/docs/17/functions-datetime.html), [session advisory locks](https://www.postgresql.org/docs/17/explicit-locking.html#ADVISORY-LOCKS), [HTTPX thread-safe Client](https://www.python-httpx.org/api/), [HTTPX timeout phases](https://www.python-httpx.org/advanced/timeouts/), and [transport retries](https://www.python-httpx.org/advanced/transports/).
