# Receipt, delivery and receiver lifecycle — Phases 1–3 + subscriptions and endpoint circuits

## Intake transaction

The API authenticates from the fixed tenant roster, validates bounded raw input, then calls synchronous database functions on a worker thread. Database calls never block the event loop. A small ASGI middleware rejects excess requests without waiting; it releases its slot even on errors. Swagger and health are public; all tenant routes require credentials.

`publish()` uses a pooled autocommit connection and **one explicit transaction**:

1. `SELECT singleton FROM admission_guard FOR UPDATE` is the first statement, by itself.
2. In the next statement, resolve `(tenant_id, idempotency_key)`. Equal bytes return the original receipt; different bytes return 409. The hash is stored for later use but is not used as a substitute for byte equality.
3. For a new event, extract the optional top-level `type` from the raw JSON. Validate a present value against `[A-Za-z0-9][A-Za-z0-9._-]{0,63}`; no wildcard is allowed. Select tenant endpoints with an `EXISTS` subscription match on this exact type or `*`, ordered by alias/UUID. Missing type matches only `*`. Reject zero destinations as `no_endpoints` if none are registered, otherwise `no_matching_endpoints`.
4. Count ready and leased deliveries globally and for the tenant. Check `used + matching fanout` against both caps.
5. Read database clock time after obtaining the guard. Refill with `min(burst, balance + rate * max(0, now - last_refill))`; advance last_refill to `max(now, last_refill)`. PostgreSQL numeric preserves fractional tokens.
6. Insert the immutable event, insert one delivery per frozen endpoint, and debit exactly one token. Read the immutable receipt within the same transaction.
7. Commit, return the pooled connection, then return 202. Any exception rolls back everything, including token/refill state.

READ COMMITTED matters: a guard waiter must acquire a new statement snapshot **after** the prior holder commits. Combining locking and admission checks into one SQL statement can use a stale snapshot. Guard serialization makes count-based admission correct without counters. Manual replay uses the same guard protocol before locking its delivery row. The global guard is intentionally a throughput bottleneck suitable for this project's first phase; benchmark before redesigning it.

Registration also uses one explicit transaction: guard, existing binding/subscription lookup, tenant endpoint count/cap, endpoint plus subscription inserts, commit. The API accepts a trusted alias and optional `event_types` (omitted means `["*"]`), rejects unknown fields, and requires 1–16 distinct ordinary types or the single wildcard. Repeated bindings and equivalent sets (ignoring order) return the existing endpoint before the cap check. Changed bindings return `immutable_binding_mismatch`; changed sets return `immutable_subscriptions_mismatch`, both 409. A failed subscription insert rolls back the endpoint and every earlier subscription insert.

`subscriptions` has primary key `(tenant_id,endpoint_id,event_type)` and a composite foreign key to `endpoints(tenant_id,id)`. Its text column uses deterministic `C` collation for ASCII, case-sensitive matching; SQL checks the per-row format and uniqueness, while registration enforces set cardinality and wildcard exclusivity. The existing immutable-row trigger prevents updates/deletes. Only initial registration inserts subscriptions; no API can append or replace them. Ordinary clients have no DB access. Runtime processes use restricted roles; the initializer grants sender SELECT/INSERT on this table.

Routing happens at acceptance so backlog admission and destination creation share one atomic decision. `EXISTS` returns each endpoint at most once. The stored delivery rows are the frozen destination set: later endpoint registrations cannot change receipts, and retries/replay never consult subscriptions. Legacy accepted payloads bypass new type validation on an exact-byte retry. New events parse the existing payload for routing only; raw bytes and SHA-256 remain untouched, with no redundant type column. There are no dynamic subscription changes, hierarchies, regex subscriptions or payload filters. Event and endpoint immutability triggers remain in place.

Status operations each use one explicit read transaction and tenant predicates before accessing history. Their membership is immutable; future mutable status/history is a live view at READ COMMITTED, not a cross-statement historical snapshot. Independent keyset pagination bounds both audit lists. Readiness uses a small read transaction. Bootstrap creates schema and tenants atomically in an empty database.

## State and ownership

| Rows | Writer and rule |
| --- | --- |
| `admission_guard` | Bootstrap inserts the singleton; admission paths lock it; never remove it |
| `tenants` | Bootstrap seeds; intake updates the bucket under the guard |
| `endpoints` | Registration under guard; immutable afterward |
| `subscriptions` | Inserted with the endpoint under the guard; immutable type membership |
| `events` | Intake under guard; immutable raw bytes, hash, key and acceptance time |
| `deliveries` | Intake inserts ready/run 1/generation 0/claim count 0; scheduler claims, settles and expires |
| `attempts` | Scheduler inserts one open row per confirmed claim and closes only that generation |
| `replays` | Operator replay writes immutable command receipts with the guarded transition |

```text
new event -> ready -> leased -> succeeded
              |        |  |
              |        |  +-> dead (terminal result / exhausted run)
              |        +----> ready (retry / expired lease with remaining budget)
              +-------------> dead (deadline / claim budget exhausted)
```

Every claim increments lifetime `generation` and per-run `claim_count`. A committed claim is an attempt even if the process dies before HTTP begins. Manual replay increments the run and resets only its claim count and deadline. Delivery ID, endpoint, payload, first creation time and lifetime generation survive every run.

Checks constrain state names, counters, outcome sizes and lease/terminal field consistency. A leased row alone has a non-null lease; terminal rows alone have a terminal timestamp. Composite foreign keys force each delivery's tenant to match both event and endpoint. Unique event keys and event/endpoint pairs prevent duplicate receipts and fan-out rows. UTC-aware `timestamptz` is used throughout.

## Index purpose

| Index | Purpose |
| --- | --- |
| Event unique `(tenant_id,idempotency_key)` | Idempotency lookup |
| Event unique `(tenant_id,id)` | Tenant-scoped status lookup and composite FK target |
| Endpoint unique `(tenant_id,alias)` / `(tenant_id,id)` | Alias registration and composite FK target |
| Subscription primary key `(tenant_id,endpoint_id,event_type)` | Unique tenant-scoped membership and indexed `EXISTS` probe |
| Delivery unique `(event_id,endpoint_id)` | Exactly one delivery per frozen destination |
| `ready_global (available_at,id) WHERE ready` | Oldest eligible global claim scan |
| `ready_tenant (tenant_id,available_at,id) WHERE ready` | Oldest eligible delivery seek within a fair-scheduling tenant turn |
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

1. Collect completed futures, call `result()` to observe exceptions, and attempt fenced settlement. With circuit breaking enabled, update health only after accepted committed settlement; an inconclusive probe reopens. Remove a future only when it is done, including stale completions.
2. Run a sweep of at most 100 discovered expired leases or exhausted/overdue ready rows. This runs even if all worker slots are occupied.
3. During cold startup, check whether **any** leased row remains. Wait/reap until none remains before claiming even unrelated work. A bounded sweep may need multiple iterations.
4. Count tenant/endpoint usage from all remaining futures, including expired-but-running calls. For each free slot, combine saturated endpoints with circuit-blocked endpoints, then query one eligible row with those endpoints, saturated tenants and every locally active delivery ID excluded **before** `ORDER BY available_at,id LIMIT 1`.
5. Submit only that committed claim and add its future to the map. An eligible OPEN endpoint becomes HALF_OPEN only after successful submission. The map has at most W entries; no query batch is enqueued. A free executor thread alone is not permission to submit.
6. Wait up to 0.1 seconds using futures/Event waits (local monotonic time). Every next iteration checks DB state; no transaction remains open while waiting.

Submission failure stops further claims. Known outstanding futures are observed and settled; the confirmed claim without a returned future retains its lease for recovery, and the dispatcher exits. A claim function never returns before COMMIT completes, so an uncertain claim commit never causes a send. Unexpected worker exceptions are logged by exception type and delivery/generation only; no guessed settlement is written. A fatal DB error leaves uncertain claims to recovery, drains/observes workers and exits without reconnecting. Keyboard shutdown sets an Event; the scheduler stops accepting work and settles the remainder. Hard termination is covered by leases. HTTP phase timeouts do not bound total drain duration; Compose's 40-second grace can end in a hard kill.

## Endpoint circuit breaker (Extension 2)

Per-delivery backoff cannot suppress a stream of different deliveries to one failing endpoint. `app/circuit_breaker.py` adds one scheduler-owned dictionary keyed by endpoint UUID. Each `Circuit` stores only `state`, `failures` and `cooldown_until`; absent records mean CLOSED. Workers know nothing about it. `Settings` defaults to disabled, threshold 5 (integer 1–1,000) and cooldown 30 seconds (finite `(0,3600]`). README gives Compose/local commands and the isolated real-HTTP demonstration. No SQL migration is required for circuit breaking.

```text
CLOSED -- consecutive qualifying failures reach threshold --> OPEN
OPEN   -- cooldown elapsed + old local futures drained
          + eligible delivery successfully submitted ------> HALF_OPEN
HALF_OPEN -- accepted healthy response --------------------> CLOSED (count = 0)
HALF_OPEN -- failure / neutral / stale / exception ---------> OPEN (new cooldown)
```

`blocked_endpoints(in_flight)` computes exclusions without transitioning on a timer. The scheduler unions these with endpoint concurrency limits before `claim_next`, retaining the same FIFO/fair SQL filter. The union is recalculated per free slot; `submitted()` changes OPEN to HALF_OPEN before the next selection. HALF_OPEN excludes every further claim for that endpoint. Ordinary availability, deadline, budget, tenant caps and global capacity still apply. No eligible work means the existing polling wait. Blocked endpoints consume no claims, attempts, leases, generations or worker slots; no synthetic health requests or additional scheduler is introduced.

While OPEN, old futures occupy their ordinary slots, including after lease expiry. Their deliveries settle or recover normally, but cannot change health, restart cooldown or close OPEN. Even after cooldown, those futures must all be removed before a probe starts. Therefore, the only HALF_OPEN future must be the probe: no probe ID, circuit generation/epoch or additional in-flight map is needed.

Circuit health remains separate from `policy.decision`:

| Signal | Circuit interpretation |
| --- | --- |
| HTTP 408/429/5xx; `connection_error`, `connection_interrupted`, `timeout` | Qualifying failure |
| Valid HTTP with existing `success` or `terminal` policy kind | Healthy responsiveness, including 400/redirects; delivery semantics unchanged |
| `missing_secret`, `invalid_destination`, `tls_certificate`, `lease_expired`, invalid status or unknown local outcome | Neutral; no CLOSED counter change |
| Stale settlement or unexpected worker exception | No health evidence; reopen only if this was the HALF_OPEN probe |

A timeout is a practical signal rather than definitive unavailability. A healthy signal closes a probe without promising delivery success: HTTP 400 still settles dead. CLOSED failures count in the order the scheduler processes accepted outcomes; healthy resets, neutral neither increments nor resets. This is consecutive counting, not a rolling rate window.

`step()` obtains the result, calls `queue_store.settle`, uses its Boolean **after transaction commit**, then removes the future with existing accounting. Rejected/stale results cannot affect CLOSED or OPEN; inconclusive HALF_OPEN results reopen for a full cooldown. Worker exceptions also reopen probes while retaining recoverable leases. If settlement raises a database exception (including uncertain commit), no health update occurs: the existing fatal shutdown drains workers and exits. That terminated instance's state is discarded on restart; no reconnect or guessed settlement is added.

The injected default `time.monotonic()` clock measures cooldowns only. Database clocks still fence ownership/deadlines; log timestamps are descriptive wall time. `metrics.emit` emits `circuit_opened`, `circuit_probe_started`, `circuit_closed`, `circuit_reopened`, with endpoint, previous/new states, bounded reason and failure count. There is no repeated poll event, arbitrary HTTP text or credential logging.

OPEN changes no durable state, due time, retry budget or deadline. Sweeps continue with every endpoint blocked; deadlines can kill ready deliveries during cooldown. Replay retains its identity/budget behavior and uses the same eligibility checks. Restart forgets health and starts every endpoint CLOSED while preserving the inherited-lease startup barrier. In-memory ownership fits the single dispatcher and keeps the extension compact; persistent/distributed circuit breaking is out of scope. Local draining cannot prove that remote handlers have stopped after a timeout or restart.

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

Attempt `claimed_at`, `lease_until` and `finished_at` are database times. `started_at` remains NULL in Phases 2 and 3: the scheduler cannot durably attest the exact instant of HTTP start without a separate worker DB write, and a committed claim may never have sent. A successful outcome records bounded HTTP status/category; lease recovery means the send/effect is uncertain. Attempt history retains the observed category (e.g. `http_503`), while delivery `last_outcome` can explain why it ended (`attempt_limit`, `deadline`, `retry_deadline`). The API exposes this history through its existing tenant-scoped reads; no receipt field changes.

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

Headers are `Webhook-Version: v1`, `Webhook-Timestamp: T`, `Webhook-Endpoint-ID: E`, `Webhook-Delivery-ID: D`, `Webhook-Signature: signature`, and `Content-Type: application/json`. The signing helper uses standard-library `hmac`/`hashlib`; tests include a fixed independently computed OpenSSL digest. The worker takes a clock input for deterministic timestamp tests and recomputes the send timestamp on every attempt (same-second attempts may have equal timestamps). Delivery ID is stable across retries and manual replay. Endpoint secrets are provisioned per immutable destination; no secrets, payload dumps, response bodies or arbitrary exception messages are persisted or logged by the dispatcher.

A late 2xx means the receiver may have accepted the operation while the sender rejects the stale result. A dead row can mean permanent rejection, exhaustion before send, or an effect whose acknowledgement was lost. Lease expiry and dispatcher restart cannot cancel an HTTP operation already running at the receiver. The independent receiver deduplicates effects using stable endpoint/delivery identity, even when sender acknowledgement is lost. Local caps apply to tracked futures in a live dispatcher, not to remote work continuing after a crash or connection loss. The startup barrier is a conservative lease handover, not proof that all remote effects have ended.

## Compatibility, verification and limits

Phases 2/3 and circuit breaking need no sender SQL migration. The subscription extension requires the one-time `sql/migrate_subscriptions.sql` on pre-subscription databases, with services stopped: BEGIN, acquire the admission guard, create the constrained table, backfill every existing endpoint with `*`, install the immutable trigger, COMMIT. DDL and backfill roll back together on failure; no existing rows are rewritten. Rerun `receiver-init` afterward for runtime SELECT/INSERT grants. Fresh `sender.sql` already includes the table and trigger. README provides the exact commands. Do not rerun bootstrap against initialized data, reset volumes, modify existing bindings or rewrite old deadlines. The Compose project/image names stay `webhook-phase1` to retain existing data and configuration. Stored events/receipts, tenant auth, raw-body validation and admission guard semantics are preserved.

The database keeps fsync, synchronous_commit, full_page_writes, data checksums and persistent volumes. A 202 means its transaction committed. Tests use the separate test-db server and a per-run random disposable database. Queue tests use real PostgreSQL sessions, locks and injected transactional failures; scheduler tests combine real DB state with bounded slow fake calls. Unit tests cover deterministic policy/clock/signing and HTTP failures; a real loopback HTTP test and Compose fresh-event demonstration cover actual sockets and signature verification. The lost-COMMIT-acknowledgement test deliberately commits then raises, so it covers the uncertain outcome without dropping the live database network.

Deliberate limits: one dispatcher, no async delivery queue or broker, no retention cleanup, no external business system. Historical rows keep growing. External public HTTPS, real network partitions, OS process kills at every instruction and power loss are not exhaustively fault-injected. DNS/progress behavior and HTTP timeouts cannot guarantee a hard wall-clock completion bound. The only test-suite warning is the existing Starlette/AnyIO deprecated BlockingPortal alias; pinned dependencies are retained.

The lifecycle uses one small scheduler class and frozen records, direct SQL, one shared finish-under-lock helper for settlement/reaping, and one pure retry decision. The combined receipt/status/lifecycle module could be split if it grows; currently keeping its SQL together makes transaction ordering visible. Retry/HTTP defaults intentionally remain a small Settings record instead of a generic configuration or task framework.

Reference semantics: [PostgreSQL clock functions](https://www.postgresql.org/docs/17/functions-datetime.html), [session advisory locks](https://www.postgresql.org/docs/17/explicit-locking.html#ADVISORY-LOCKS), [HTTPX thread-safe Client](https://www.python-httpx.org/api/), [HTTPX timeout phases](https://www.python-httpx.org/advanced/timeouts/), and [transport retries](https://www.python-httpx.org/advanced/transports/).


## Phase 3 scheduling and replay

`SCHEDULING_POLICY=fifo` retains the global `(available_at,id)` ordering. `fair` keeps the sorted provisioned UUID roster (1–128 tenants) and the last successfully claimed tenant. Starting strictly after that cursor, it wraps once and seeks one due delivery using `ready_tenant`. Saturated tenants are skipped; saturated endpoints and every active local delivery ID are excluded inside the same SQL selection in both policies. An old capped endpoint cannot mask a later eligible endpoint. Failed searches never advance the cursor and stop after one roster cycle. A successful claim advances it, then the scheduler repeats only while a local slot is free. Both policies share the original guarded UPDATE, attempt INSERT and commit boundary.

Fairness is an opportunity to **start while eligible**, not equal throughput or completion time. Blocked I/O is nonpreemptive. The cursor is deliberately in memory and resets before the lowest UUID on restart; repeated restarts can bias early opportunities. The fixed roster must contain every provisioned tenant. No backlog list or separate scheduler is constructed.

Replay requires both tenant bearer credentials and the distinct `X-Operator-Token`. Its transaction takes `admission_guard`, then locks the owned delivery. It first returns an existing `(delivery_id,from_run)` audit receipt, regardless of the current state, age or exhausted quota. Otherwise it requires dead state, matching `expected_run`, age no more than seven days from first creation, one token and one free global/tenant backlog slot. Audit insertion, ready transition, per-run reset and token debit commit together. A final-slot intake race cannot admit both. Claims/settlements never acquire the admission guard after a delivery lock, avoiding reverse lock ordering. The authenticated operator has one provisioned audit identity; client-supplied operator names are not accepted.

## Independent receiver and retention

The same PostgreSQL container holds databases `sender` and `receiver`. `sender_runtime` has DML only on sender tables and cannot connect to receiver; receiver roles have no sender-table privileges. `receiver_runtime` writes receiver tables; `receiver_reader` is SELECT-only. Neither runtime role owns tables, creates schemas, inherits another role, or has superuser capabilities. Initialization preserves the original administrator password, sender tables, endpoint URLs/IDs/secrets and named volumes. Sender containers mount only configuration and, for dispatch, destination signing secrets. They cannot read receiver DB/control credentials. The retained administrator files are available only to explicitly invoked local tools.

The receiver is a separate Uvicorn process reached over HTTP at the existing alias URLs. A route maps to its expected endpoint UUID and secret. Bounded raw JSON reads reuse the HTTP boundary helpers; no sender database/pool is used. An independent HMAC computation verifies v1, canonical delivery UUID, expected endpoint, timestamp within 300 seconds and exact raw bytes with `compare_digest`. Duplicate identity headers, stale timestamps and tampering are rejected before database writes.

A verified arrival increments `arrivals` in its own transaction, even when a scripted rejection or business rollback follows. The business transaction explicitly inserts `(endpoint_id,delivery_id)` into `inbox` with `ON CONFLICT DO NOTHING RETURNING`; only a returned row increments `business.effects`. Both writes roll back together. The HTTP 204 is sent only after commit. Concurrent duplicates serialize on the unique key: at most one mutation, and exactly one when a fresh verified transaction commits. The counter is the complete business effect in this lab; this guarantee does not extend to external side effects outside that transaction. Sender attempts alone never prove arrivals.

Event idempotency keys, deliveries, attempts, replay receipts and receiver inbox identities are retained throughout this lab. Any future cleanup must keep publisher dedupe records for the full accepted-key retry contract, replay receipts for command retries, and receiver inbox keys through **every possible resend/manual replay plus in-flight remote lifetime**. A seven-day replay cutoff alone is insufficient: an allowed final replay has its own horizon, and remote handlers can outlive sender leases. Do not delete inbox keys while those resends can still occur.

## Phase 4 measurement contract (no benchmark run here)

Structured process events include acceptance, duplicate submission/replay, cause-specific rejection, claim, settlement with resulting state, expiry, stale settlement, replay, and actual tracked-future count/peak. IDs appear in traces, not unbounded aggregate labels. `app.metrics` reports four-state counts, oldest due age and mean first-claim/current-terminal latency from durable timestamps; attempts and replay times allow per-run analysis. Null `started_at` still means no durable sender assertion of HTTP arrival. Receiver arrival/commit/rollback logs and the separate read-only observer supply receiver evidence. Compose rotates logs at 10 MiB × 3 per service; there is no in-memory metrics buffer.

Fault controls require `LOCAL_DEMO=1`, `RECEIVER_FAULTS=1` and a separate control token; normal Compose defaults to disabled. There is one control row per provisioned endpoint and at most 32 scripted statuses. See README for exact controls. Error scripts run before business acceptance. Delay/gate controls run after commit without holding a DB connection; their HTTP handlers can outlive sender timeouts. The externally observed one-shot gate permits a future crash runner to stop a dispatcher after receiver commit and before its reply. No full crash matrix or Phase 4 load sweep is performed here.
