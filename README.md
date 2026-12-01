# Webhook delivery service — Phase 3 + subscriptions and endpoint circuits

Synchronous FastAPI/PostgreSQL sender with event-type subscriptions, selective fan-out, FIFO or fair tenant scheduling, optional endpoint circuit breakers, bounded HTTP workers, finite retries, operator replay and an independently running transactional receiver. Stable receipts, destination identities and exact signed bytes are preserved. There is one dispatcher, no broker, ORM, dashboard or additional infrastructure.

## Build, initialize and start

Requires Docker Compose v2 and Python 3. Images remain Python 3.12.12 / PostgreSQL 17.7 with pinned dependencies. Run from this repository:

```sh
python3 -m scripts.local_fixture
python3 -m scripts.phase3_fixture
# Define once in this shell; both environment files are required.
dc() { docker compose --env-file .local/compose.env --env-file .local/phase3.env "$@"; }
dc build api
dc up -d --wait db
# ONLY for a fresh, empty sender database; OMIT on an existing installation:
dc run --rm bootstrap
# Existing pre-subscription databases: apply the migration below before continuing.
# Both fresh and existing installations; safe to repeat:
dc run --rm receiver-init
dc up -d --wait api receiver dispatcher
dc run --rm tests
dc ps
```

`bootstrap` refuses an initialized database. `receiver-init` adds the separate receiver database and restricted runtime/reader roles; repeats preserve inbox, business state and passwords. The original `sender` administrator remains available for explicit local initialization, but API/dispatcher now connect as `sender_runtime`. They cannot connect to receiver. Receiver roles cannot access sender tables, and `receiver_reader` cannot write. API mounts only config; dispatcher additionally mounts the signing-secret subset; receiver mounts only its own route/secret/control config. No administrator, receiver or operator plaintext credentials are mounted into sender processes.

The project/image name `webhook-phase1`, named volumes, existing endpoint UUIDs, URLs, signing secrets, accepted payloads and receipts remain unchanged. `.local/phase3.env`, `signing.json` and `receiver.json` are additive private files. Existing quotas are retained; fresh fixtures use the defaults below. Demo tenant/operator/signing credentials from Phase 1 remain public-by-design local material. Keep `LOCAL_DEMO=1` local; nonlocal sender bindings require HTTPS. Stop without deleting data using `dc --profile tools down`.

Tests use the separate `test-db` server and randomly named disposable sender and receiver databases. Only those fixtures are cleared/dropped. Tests also create and remove uniquely named restricted roles; installed databases are never reset.

### Upgrade an existing sender database

Stop the services and any demo runners before applying this **one-time** migration. It transactionally creates `subscriptions` and backfills every registered endpoint with `*`; existing events, receipts, deliveries and attempt history remain unchanged. Fresh bootstrap already includes this table, so skip the migration on fresh installations. Reapplying fails without changing data.

```sh
dc stop api dispatcher receiver
dc build api
dc up -d --wait db
dc exec -T db psql -U sender -d sender -v ON_ERROR_STOP=1 < sql/migrate_subscriptions.sql
dc run --rm receiver-init  # grant sender_runtime SELECT/INSERT on subscriptions
dc up -d --wait api receiver dispatcher
```

Do not rerun bootstrap or delete volumes. `/readyz` rejects an unmigrated schema. Keep services stopped if migration or role initialization fails.

## API and admission

Open http://localhost:8000/docs. Tenant bearer tokens are in the local fixture's `secrets.json`. Tenant identity comes from authentication, never request fields. Foreign and unknown delivery/event UUIDs return the same 404.

| Route | Behavior |
| --- | --- |
| `POST /v1/endpoints` | Provisioned alias plus optional immutable `event_types`; 201 new / 200 equivalent set |
| `POST /v1/events` | Bounded raw JSON object, optional `type`, `Idempotency-Key`; stable committed 202 receipt |
| `GET /v1/events/{id}` | Frozen destination membership and current state |
| `GET /v1/deliveries/{id}` | Current run/state, prior attempts and replay receipts |
| `POST /v1/deliveries/{id}/replay` | Tenant bearer **plus** `X-Operator-Token`; body `{"expected_run":1,"reason":"investigate lost reply"}` |
| `GET /healthz`, `GET /readyz` | Process liveness / schema readiness |

Register with `{"alias":"primary","event_types":["order.created","payment.completed"]}`. Omitted `event_types` means `["*"]`. Supply 1–16 distinct strings; ordinary types match `[A-Za-z0-9][A-Za-z0-9._-]{0,63}` (1–64 ASCII characters). `*` must stand alone. Unknown request fields, duplicates, empty lists and malformed values are rejected. Trusted aliases and endpoint caps still apply. Repeating an alias with the same set in any order returns 200 and its original ID; another set returns 409 `immutable_subscriptions_mismatch`. Binding drift still returns `immutable_binding_mismatch`.

Publish `{"type":"order.created","order_id":101}` to match that exact, case-sensitive type and all wildcard subscribers. A missing `type` reaches only wildcard subscribers; a present `type` must use the ordinary format (`*` and null are invalid). The original bytes and hash are retained. Identical previously accepted bytes return the stored receipt before type validation or routing, including legacy payloads. No registered endpoints gives 422 `no_endpoints`; existing endpoints with no match gives 422 `no_matching_endpoints`. Neither creates work nor consumes a token.

Routing occurs at acceptance under the admission guard: matching endpoints determine backlog admission and the deliveries inserted in the same transaction. Each destination appears once, ordered by alias/UUID in receipts. Subscriptions cannot be changed or extended after registration. Later registrations cannot change accepted destinations; retries and replay use the stored delivery identity. There are no topic hierarchies, patterns, payload filters or subscription-update API.

Replay reasons are 1–256 characters, nonblank and without NUL. Successful commands return 202 with their stored audit receipt (`delivery_id`, `from_run`, `to_run`, operator identity, reason, replay time). Repeating an authorized command returns that original receipt even after the new run is terminal or quotas are exhausted. Replays require an owned dead delivery, matching run and age within seven days from first creation. Each new replay costs one token and one backlog slot. It keeps the delivery/endpoint/payload identity and lifetime generation, resets per-run claim count and grants a new start horizon.

| Status | Cause-specific `detail.reason` |
| --- | --- |
| 401 / 403 | `invalid_credentials` / `operator_required` |
| 409 / 410 | `idempotency_conflict`, `immutable_binding_mismatch`, `immutable_subscriptions_mismatch`, `replay_conflict` / `replay_too_old` |
| 429 | `tenant_rate`, `tenant_backlog`, `endpoint_cap` |
| 503 | `global_backlog`, `server_saturated`, `pool_busy`, `guard_busy`, `database_timeout`, `database_unavailable` |
| 422 / 413 / 415 | Invalid input/alias, `invalid_event_types`, `invalid_event_type`, `no_endpoints`, `no_matching_endpoints` / body too large / content type |

New publishes cost one token regardless of fan-out. Delayed ready retries and leased deliveries remain outstanding. Duplicate accepted keys resolve before capacity/rate checks; changed bytes give 409. Guard-serialized checks prevent concurrent intake/replay from taking the same final slot. Quota errors include a Retry-After hint, not a reservation.

Bodies are bounded at 65,536 bytes with a five-second read timeout, including chunked/understated Content-Length input. JSON whitespace/order remain significant. Keys are 1–128 printable non-space ASCII characters. History uses independent `after_generation` / `after_run` cursors and `limit=20` (1–100). Dedupe records are retained for this entire lab; see DESIGN for the required relationship to replay and in-flight lifetime before any future cleanup.

## Configuration and scheduling

| Scope / setting | Starting default | Supported range / configuration |
| --- | --- | --- |
| Dispatcher W / tenant slots / endpoint slots | 8 / 4 / 2 | Each 1–128; `WORKERS`, `TENANT_CONCURRENCY`, `ENDPOINT_CONCURRENCY` |
| Scheduling policy | `fifo` | `SCHEDULING_POLICY=fifo` or `fair` |
| Endpoint circuit breaker | `false` | `CIRCUIT_BREAKER_ENABLED=true` or `false` (case-insensitive) |
| Consecutive circuit failures | 5 | Integer 1–1,000; `CIRCUIT_BREAKER_FAILURE_THRESHOLD` |
| Circuit cooldown | 30 seconds | Finite `(0,3600]`; `CIRCUIT_BREAKER_COOLDOWN_SECONDS` |
| Sender global outstanding backlog | 2,000 | 1–1,000,000; `GLOBAL_CAP` on API |
| Tenant backlog / endpoint cap | 500 / 8 | 1–1,000,000 / 1–8; tenant config seeded into DB |
| Tenant token refill / burst | 10 operations/s / 20 | 0.001–100,000 / 1–100,000; tenant config seeded into DB |
| Lease / claims per run | 30 seconds / 5 | `(0,3600]` / 1–100; `LEASE_SECONDS`, `MAX_CLAIMS` |
| New/replayed run start horizon | 600 seconds | 1–604,800; `DELIVERY_LIFETIME` on API |
| Replay age since first creation | 604,800 seconds | 1–604,800; `REPLAY_MAX_AGE` on API |
| Retry full-jitter base / cap | 1 / 60 seconds | `0 <= base <= cap <= 3600`; `RETRY_BASE`, `RETRY_CAP` |
| Idle poll / sweep size | 0.1 seconds / 100 | `(0,10]` / 1–1,000; `POLL_INTERVAL`, `SWEEP_LIMIT` |
| Tenant roster | Two local tenants | 1–128 tenants, at most 1,024 trusted bindings |
| API concurrency / DB pool | 16 / 4 | Settings record; maximum 256 / 128 |
| HTTP connect/read/write/pool timeouts | 2 / 5 / 5 / 1 seconds | Explicit in `worker.make_client` |

Tenant quotas are authoritative persisted rows. Editing config changes fresh provisioning only; it does not silently rewrite existing tenant quotas. Intentional quota changes use a maintenance transaction that locks `admission_guard` first, then updates the chosen tenant's rate/burst/backlog, clamping balance to the new burst. The tests explicitly use burst 10/rate 2/backlog 100 and override caps per scenario. The live demo explicitly overrides W/tenant/endpoint to 2/1/1 and claim budget to 1; it prints retained provisioned quotas rather than changing installed data.

Example: `SCHEDULING_POLICY=fair WORKERS=8 TENANT_CONCURRENCY=4 ENDPOINT_CONCURRENCY=2 dc up -d dispatcher`. Policy changes apply after process restart. Existing absolute delivery deadlines and registered bindings are never rewritten.

FIFO selects the globally oldest eligible `(available_at,id)`. Fair mode scans the sorted provisioned tenant UUID roster strictly after the last successful tenant, wrapping once; it grants one oldest eligible delivery per turn and repeats while slots remain. Both policies filter saturated tenants/endpoints and every locally active ID **before** ordering/selection, so an old capped endpoint cannot hide another endpoint. Failed searches do not advance the cursor. Restart resets it before the lowest UUID. Fairness means opportunity to start while eligible; blocked I/O cannot be preempted.

A session advisory lock permits one dispatcher per sender database. One bounded future map counts expired-but-running calls until completion. Startup drains inherited leases through recovery before claiming. A DB connection failure stops claims and requires restart; no reconnect or second scheduler is introduced. HTTP phase timeouts are not total wall-clock deadlines. Sender caps constrain local futures; remote handlers can continue after timeout, dispatcher exit or restart.

### Endpoint circuit breaker (Extension 2)

Independent retries can keep many different deliveries hitting one unavailable destination. The optional circuit breaker adds endpoint health to the existing claim eligibility checks. It is disabled by default and requires no migration or additional dependencies.

| Endpoint state | Dispatch behavior |
| --- | --- |
| CLOSED | Normal claims; qualifying failures count consecutively, healthy responses reset the count, neutral outcomes leave it unchanged |
| OPEN | Block new claims during cooldown; existing requests finish normally. After cooldown, wait for all local requests to that endpoint to drain |
| HALF_OPEN | Submit one eligible ready delivery as a probe; healthy closes/resets, failure or inconclusive result reopens for a full cooldown |

Cooldown expiration alone does not start a probe: an eligible delivery, free worker and tenant/endpoint capacity must exist. Inside each worker-filling iteration, the scheduler combines circuit-blocked and concurrency-blocked endpoints in the existing SQL exclusion **before claiming**. Successful probe submission changes state to HALF_OPEN before the next selection. FIFO and fair use the same restriction. Blocked deliveries acquire no lease, attempt, generation increment or worker slot; idle dispatchers use the usual poll wait.

Health classification is separate from retry decisions. HTTP 408/429/5xx, connection errors, network interruptions and timeouts count as failures. Timeout is a practical signal, not proof of unavailability. Valid 2xx and terminal HTTP responses (including 400 and redirects) indicate responsiveness; a 400 still makes that delivery dead. Missing secrets, invalid destinations, TLS certificate errors, lease expiry, local exceptions and stale settlements are neutral. Only accepted, committed settlements update health. Outcomes arriving while OPEN cannot change health; stale, exceptional or neutral probes reopen. Database exceptions retain the existing fatal shutdown behavior.

Enable with the existing `dc` function:

```sh
dc build api
CIRCUIT_BREAKER_ENABLED=true CIRCUIT_BREAKER_FAILURE_THRESHOLD=5 CIRCUIT_BREAKER_COOLDOWN_SECONDS=30 dc up -d dispatcher
dc logs --tail=100 dispatcher
```

For local Python execution, with dependencies and the existing `DATABASE_URL`, `CONFIG_PATH`, `SECRETS_PATH` and applicable `LOCAL_DEMO` environment configured, and destinations reachable:

```sh
CIRCUIT_BREAKER_ENABLED=true CIRCUIT_BREAKER_FAILURE_THRESHOLD=5 CIRCUIT_BREAKER_COOLDOWN_SECONDS=30 python3 -m app.dispatcher
```

Use only one dispatcher. Restart with `CIRCUIT_BREAKER_ENABLED=false` to disable. Invalid flags, fractional thresholds, nonpositive/nonfinite cooldowns and values above the documented bounds are rejected.

The scheduler alone owns a small dictionary keyed by endpoint UUID. An injectable `time.monotonic()` clock controls cooldowns. Restart loses health history and starts CLOSED; inherited leases still follow the original startup recovery barrier. This uses consecutive failures in scheduler settlement order, not a rolling failure-rate window or distributed coordination. Already-running requests are never cancelled and may fail after the threshold is reached. OPEN does not alter the four delivery states, `available_at`, retry budgets or deadlines. Sweeps can still expire deliveries; replayed work obeys the same eligibility restrictions. Opening does not pause deadlines or guarantee eventual delivery.

Transition-only JSON events are `circuit_opened`, `circuit_probe_started`, `circuit_closed` and `circuit_reopened`, with endpoint ID, previous/new state, bounded reason and failure count. Polls do not repeat transition logs; no response body or credential is included.

## Receiver controls and observations reserved for Phase 4

The receiver uses the existing `http://receiver:9000/<tenant>/<alias>` routes and exact v1 signing protocol. It checks signed identities, a ±300-second timestamp tolerance and raw bytes. Verified arrivals commit independently. Inbox insertion and the endpoint counter increment share one transaction; only a fresh `(endpoint_id,delivery_id)` increments the counter. A 204 follows commit. Invalid signatures never write business state. The old `scripts/http_fixture.py` remains only for the unchanged Phase 2 socket unit test.

Controls are **off by default**, unavailable at the API host, and require both local opt-ins plus `X-Control-Token` from the separate receiver control credential. With `RECEIVER_FAULTS=1`, POST `/_local/faults/{endpoint_id}` on the receiver:

| JSON control | Effect |
| --- | --- |
| `{"slow_headers":0.4}` | Delay every successful response after commit; 0–30 seconds |
| `{"statuses":[429,503,400]}` | Consume at most 32 scripted pre-accept errors; allowed 400/401/403/404/410/422/429/503; then accept normally |
| `{"commit_delay":6}` | Commit, then delay the next non-scripted reply once; 0–30 seconds |
| `{"rollback_once":true}` | Fail after the next fresh inbox insert and before the counter; both roll back; reply 503 |
| `{"gate_once":true}` | After commit, set observable `gate_entered`, then wait for external release, at most 30 seconds |
| `{"release":true}` | Release that gate without replacing other controls |
| `{}` | Clear endpoint controls; omitted fields reset to defaults |

Controls can be combined. Scripts run before any business transaction. The post-commit gate and delay run without an open transaction/connection; an external runner can read the gate, kill the sender, then release the receiver. Invalid requests do not consume controls. No full crash matrix or Phase 4 benchmark has been run.

```sh
dc run --rm --no-deps api python -m app.metrics
dc run --rm --no-deps phase3-demo python -m receiver.observe
dc run --rm --no-deps phase3-demo python -m receiver.observe --delivery e864413e-f0da-4bd4-8c89-4dd81cb36bc8
dc logs --tail=100 api dispatcher receiver
```

Sender events: acceptance, duplicate submission, rejection by bounded reason, claim, settlement/resulting state, expiry, stale settlement, replay/duplicate replay and actual future count/peak. DB summaries expose state counts, oldest due age and mean first-claim/current-terminal latency. Durable creation/claim/finish/replay timestamps support per-run calculations. Receiver evidence comes from `arrivals`, `inbox`, `business`, `faults` and arrival/commit/rollback logs through the independent SELECT-only reader. Sender records alone do not prove arrival. Logs rotate at 10 MiB × 3 per service; no unbounded metrics or task buffer is used.

## Demonstrations and executed results

Circuit breaker demo (real signed HTTP and the receiver's existing fault controls):

```sh
dc build api
dc run --rm tests
dc run --rm tests python -m scripts.circuit_breaker_demo
```

The demo creates and drops only its own random sender/receiver databases on `test-db`, starts a separate loopback receiver process, and uses the normal dispatcher/advisory lock. It requires no installed services or subscription changes. It publishes six deliveries each to Alpha and Beta, scripts repeated 503s for Alpha, and uses threshold 2 / cooldown 3 seconds / two workers. It prints transition events and delivery rows at each checkpoint, verifies no extra Alpha claims or timestamp changes while blocked, restores Alpha, observes one probe and drains the remaining work. Temporary processes and fault controls are cleaned up on exit.

Extension 2 verification: baseline **199 passed in 14.77s**; final full suite **250 passed in 13.85s**, with the existing Starlette/AnyIO deprecation warning. Tests cover monotonic cooldown boundaries, health classification, both-policy claim exclusions, single probes, old in-flight requests, stale/exceptional probes, uncertain settlement commit, deadline sweeps, replay, restart recovery and disabled behavior. The subscription demo was rerun successfully: **four events / eight deliveries**, exact bytes and identical duplicate receipts.

Executed demo: **12 succeeded, 14 attempts, 14 receiver arrivals, 12 inbox keys and 12 business effects**. All six healthy Beta deliveries completed while Alpha remained OPEN. Observed Alpha trace (fields abbreviated):

```text
23:20:17.533655Z circuit_opened        CLOSED -> OPEN      failure_threshold  count=2
23:20:20.554907Z circuit_probe_started OPEN -> HALF_OPEN   probe_submitted    count=2
23:20:20.583655Z circuit_closed        HALF_OPEN -> CLOSED healthy_response   count=0
```

Endpoint: `03077e01-cb56-545a-81ec-bc4e1cdda4cc`. Alpha stayed ready during cooldown, then had one leased probe before dispatch resumed. This is a correctness demonstration; Phase 4 performance experiments remain out of scope.

Subscription demo (safe with existing wildcard registrations):

```sh
dc run --rm tests python -m scripts.subscription_demo
```

This uses the local Alpha bindings, FastAPI's in-process HTTP client and real PostgreSQL on the existing isolated `test-db`. It creates and removes only its own randomly named demo database. It prints event/delivery IDs, compares receipts with PostgreSQL rows and checks duplicate receipts and exact bytes. It demonstrates primary=`order.created,payment.completed`, backup=`order.created,order.cancelled`, audit=`*`: `order.created` → all three, `payment.completed` → primary/audit, `order.cancelled` → backup/audit, `customer.updated` → audit. Delivery dispatch is covered by the unchanged integration suite and older demos below.

Extension 1 verification: unchanged baseline **156 passed in 10.14s**; rebuilt full suite **199 passed in 14.16s**, including 43 focused subscription cases and restricted-role registration/publication. One existing Starlette/AnyIO deprecation warning remains. The standalone subscription demo passed with **four events / eight deliveries**, verified PostgreSQL rows, exact payload bytes/hash and identical duplicate receipts. Migration backfill, failure rollback and repeat refusal were exercised in disposable PostgreSQL databases; the installed sender database was not migrated. Earlier live-demo results are retained below.

With existing work drained, run new events through the same dispatcher implementation under its advisory lock:

```sh
dc stop dispatcher
RECEIVER_FAULTS=1 dc up -d --wait api receiver
dc run --rm --no-deps phase3-demo
# Preserved Phase 2 fresh-event demo and Phase 1 stable receipt demo:
dc run --rm --no-deps delivery-demo
dc run --rm --no-deps demo
# Restore normal operation with controls off:
dc up -d --wait api receiver dispatcher
git diff --check
```

Executed against the existing installation: Phase 2 baseline **119 passed in 5.44s**; final Phase 3 image **156 passed in 12.00s**, one existing Starlette/AnyIO deprecation warning. Scheduling/replay tests cover deterministic FIFO/fair traces, idle skipping/wrap, retries, endpoint bypass, both-policy physical caps through expiry, rate refill/rejection, final-slot replay/intake races, duplicate replay, authorization, foreign IDs and audit rollback. Receiver tests use actual HTTP sockets and a separate disposable DB for concurrent duplicates, rollback, signatures, bounded input, scripted errors, post-commit gate, lost-reply replay and role isolation.

The two-tenant demo completed **six deliveries**, four alpha and two beta, with peak local futures **2**. Alpha delayed headers 0.4 seconds; both beta deliveries finished before alpha's first completion. Start trace was beta, alpha, beta, alpha, alpha, alpha (alpha was physically capped while beta progressed). Beta first-claim latency was 11.506 ms and 24.648 ms. The demo retained legacy tenant quotas rate 2/s, burst 10, backlog 100 and used global cap 2,000.

Fresh delivery **`e864413e-f0da-4bd4-8c89-4dd81cb36bc8`**, endpoint **`03077e01-cb56-545a-81ec-bc4e1cdda4cc`**, committed at the receiver, lost its reply to the five-second sender timeout and became dead in run/generation 1. Operator replay used the **same ID and bytes**, succeeded in run/generation 2, and returned the same replay receipt when repeated after success. Independent receiver evidence: **two verified arrivals, one inbox key**. Across the demo, **eight unique new deliveries produced exactly eight business increments**, including this replay. Concurrent duplicate testing independently produced two 204 replies, two arrivals and one increment; injected mid-transaction failure produced zero inbox/counter writes before retry committed once.

The original Phase 1 receipt `8d7937f4-d9f3-4be2-a438-514723b8e22c` remained unchanged. The Phase 2 fresh event `ddd06595-e7f4-4e8e-bac2-d8dbd89b7db7` also passed ready → leased → succeeded with both generation-1 signed HTTP deliveries. Repeated receiver initialization succeeded without losing inbox state. Runtime services were restored with fault controls disabled. No volumes were deleted, accepted receipts invalidated, sender database reset or existing credentials overwritten.

## Source map and size

```text
app/       api.py, intake.py, queue_store.py, dispatcher.py, settings.py, metrics.py
           circuit_breaker.py, db.py, policy.py, signing.py, worker.py, __init__.py
receiver/  app.py, observe.py
sql/       sender.sql, receiver.sql, migrate_subscriptions.sql
scripts/   bootstrap.py, local_fixture.py, phase3_fixture.py, init_receiver.py
           demo.py, delivery_demo.py, phase3_demo.py, subscription_demo.py, circuit_breaker_demo.py, http_fixture.py
tests/     conftest.py; test_api, test_intake, test_schema, test_policy, test_worker,
           test_queue, test_dispatcher, test_circuit_breaker, test_phase3, test_receiver, test_subscriptions (.py)
compose.yaml, Dockerfile, requirements.in, requirements.txt, pytest.ini
README.md, DESIGN.md
```

| New/modified source | Responsibility |
| --- | --- |
| `app/settings.py` | Validated scoped defaults, bounded roster and policy/environment switch |
| `app/dispatcher.py` | Recognizable round-robin loop, shared FIFO claims, physical accounting and future metrics |
| `app/queue_store.py` | Optional indexed tenant filter on the existing claim; preserved ownership SQL; lifecycle events |
| `app/intake.py` | Shared serialized admission; replay transaction/audit and accepted-duplicate events |
| `app/api.py` | Dual tenant/operator replay authorization, bounded input, cause-specific rejection logs |
| `app/metrics.py` | JSON operational events and read-only sender summaries |
| `receiver/app.py` | Independent HMAC verification, explicit inbox/counter transaction and protected bounded faults |
| `receiver/observe.py`, `sql/receiver.sql` | Independent SELECT-only observations; inbox, counter, arrivals and controls schema |
| `scripts/phase3_fixture.py`, `scripts/init_receiver.py` | Additive scoped credentials, safe database/role initialization and repeat checks |
| `scripts/local_fixture.py` | Fresh defaults while retaining existing fixture quotas and credentials |
| `scripts/phase3_demo.py` | Bounded fresh two-tenant/lost-reply proof over HTTP |
| `tests/conftest.py`, `tests/test_dispatcher.py` | Explicit legacy test quotas and both-policy cap/expiry coverage |
| `tests/test_phase3.py`, `tests/test_receiver.py` | Scheduling/replay races, signatures, receiver effect and privilege tests |
| `compose.yaml`, `Dockerfile` | Independent receiver, scoped mounts/roles, tools, bounded logs and packaging |
| `README.md`, `DESIGN.md` | Commands, scopes, results, transaction invariants and retention/measurement contracts |

Historical Phase 3 LOC snapshot (before this subscription extension). Physical LOC includes blank/comment lines; docs, generated fixture files and caches excluded:

| Component | Phase 2 | Phase 3 | Increase |
| --- | ---: | ---: | ---: |
| Sender application `app/*.py` | 849 | 1,044 | 195 |
| Receiver Python | 0 | 230 | 230 |
| SQL (sender unchanged 110 + receiver 31) | 110 | 141 | 31 |
| Tests | 1,251 | 1,717 | 466 |
| Supporting Python scripts | 273 | 505 | 232 |
| Compose/Docker/dependencies/test/git configuration | 219 | 277 | 58 |
| Total | 2,702 | 3,914 | 1,212 |

At Phase 3, application Python including receiver was **1,274 lines**, up **425** from Phase 2; sender-only growth was 23.0%. Receiver faults account for much of its 195-line HTTP module; its 35-line observer is separate. The subscription extension adds a small table and acceptance-time routing; dispatcher, worker, retry policy and receiver code remain unchanged.

Extension 1 adds **55 physical sender application lines** (1,044 → 1,099, including blanks/comments); schema, migration, tests, demo and documentation are counted separately. Study this extension in order: `sql/sender.sql` → `sql/migrate_subscriptions.sql` → `app/intake.py` (`valid_event_type`, registration, publish) → `app/api.py` → `scripts/init_receiver.py` → `tests/test_subscriptions.py` → `scripts/subscription_demo.py`.

Extension 2 adds approximately **121 physical sender application lines** (1,099 → 1,220, including blanks/comments). Study `app/policy.py` → `app/circuit_breaker.py` (`health`, `Circuit`, `CircuitBreaker`) → `app/dispatcher.py` (`step`, exclusions and settlement order) → `app/settings.py` / `compose.yaml` → `tests/test_circuit_breaker.py` / `tests/test_dispatcher.py` → `scripts/circuit_breaker_demo.py`. Queue SQL, workers, retry decisions and subscription routing remain unchanged by Extension 2.

Study the full project in this order: DESIGN → both SQL schemas → settings/db → intake/API replay → queue_store/dispatcher → signing/worker → receiver/app → metrics/observer → initialization/demo scripts → new tests. Transactions and loops are explicit. A future common HTTP-boundary module could remove the receiver's import of sender API helpers; no abstraction is currently needed for scheduling or inbox deduplication. No required Phase 3 check is outstanding. Full Phase 4 load/crash benchmarks, power-loss/partition testing, retention cleanup and external business effects are deliberately outside this phase.
