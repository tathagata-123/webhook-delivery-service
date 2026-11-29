# Phase 1 design and boundaries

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

| Rows | Phase 1 writer | Future writer / rule |
| --- | --- | --- |
| `admission_guard` | Bootstrap inserts the singleton | Admission paths lock it; never remove it |
| `tenants` | Bootstrap seeds; intake updates bucket under guard | Operator quota changes must coordinate with admission |
| `endpoints` | Registration under guard | Immutable for this dataset's lifetime |
| `events` | Intake under guard | Immutable raw bytes, hash, key, acceptance time |
| `deliveries` | Intake inserts ready/run 1/generation 0/claim count 0 | Scheduler claims/expires; completion records results; operator replays under guard |
| `attempts` | No writes | One row per claim keyed by `(delivery,generation)`; complete with a bounded result |
| `replays` | No writes | One audit row per `(delivery,from_run)`; reason and operator identity required |

Future transitions (documentation only):

```text
new event -> ready -> leased -> succeeded
                      |  |
                      |  +-> dead (permanent failure / exhausted run)
                      +----> ready (retry / expired lease, if still eligible)
             ready --------> dead (deadline reached)
             dead ---------> ready (manual replay: next run, under admission guard)
```

Every claim increments lifetime `generation` and per-run `claim_count`. Completion must be fenced by generation so a stale HTTP result cannot overwrite a newer lease. Replay preserves the delivery ID, increments run, resets per-run claim count, keeps generation monotonic, sets a new run deadline, clears lease/terminal state, and records its audit atomically. These operations are **not implemented** here.

Checks constrain state names, counters, outcome sizes and lease/terminal field consistency. A leased row alone has a non-null lease; terminal rows alone have a terminal timestamp. Composite foreign keys force each delivery's tenant to match both event and endpoint. Unique event keys and event/endpoint pairs prevent duplicate receipts and fan-out rows. UTC-aware `timestamptz` is used throughout.

## Index purpose

| Index | Purpose |
| --- | --- |
| Event unique `(tenant_id,idempotency_key)` | Idempotency lookup |
| Event unique `(tenant_id,id)` | Tenant-scoped status lookup and composite FK target |
| Endpoint unique `(tenant_id,alias)` / `(tenant_id,id)` | Alias registration and composite FK target |
| Delivery unique `(event_id,endpoint_id)` | Exactly one delivery per frozen destination |
| `ready_global (available_at,id) WHERE ready` | Global eligible work scan for future scheduler |
| `ready_tenant (tenant_id,available_at,id) WHERE ready` | Future per-tenant scheduling |
| `expired_leases (lease_until,id) WHERE leased` | Lease recovery scan |
| `ready_deadlines (deadline,id) WHERE ready` | Ready deadline expiry scan |
| `outstanding_tenant (tenant_id) WHERE ready/leased` | Admission backlog counts |
| `event_deliveries (tenant_id,event_id,endpoint_id)` | Receipt/status fan-out lookup |
| Attempt PK `(delivery_id,generation)` | Generation fencing identity and keyset history |
| Replay PK `(delivery_id,from_run)` | One replay per run and keyset audit |

## Next phases and deliberate limits

Keep one synchronous FastAPI process and add a **separately started dispatcher**, with one scheduler thread and W bounded HTTP threads using HTTPX and standard futures. The independent receiver simulator is another process. No transaction should span HTTP. Use immutable raw bytes for signing, secret references for credential resolution, TLS verification by default, and `follow_redirects=False`; accept destinations only from trusted immutable bindings. Sending, signatures, scheduler fairness, leases, retries, receiver behavior and replay mutations belong to later phases.

The database has fsync, synchronous_commit and full_page_writes enabled, data checksums, and persistent Compose volumes. A 202 means PostgreSQL committed before the response; a lost response is resolved by retrying the same bytes/key. There is no retention/cleanup: terminal deliveries release backlog capacity but historical data continues growing. Crash/restart durability is checked at the PostgreSQL container boundary; power-loss hardware behavior is not simulated.

The two dataclasses are configuration records. The only custom runtime middleware class is necessary to hold the bounded request semaphore; other application behavior is functions and explicit SQL/loops. The async lifespan and streaming reader are framework boundaries, not an async worker design. Tests use real sessions, barriers, DB locks, and temporary failure triggers rather than a fake database. A separate Docker test database and per-run random DB keep destructive fixture resets away from user data.
