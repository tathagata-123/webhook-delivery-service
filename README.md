# Multi-tenant webhook delivery

A FastAPI service queues webhooks in PostgreSQL and delivers signed HTTP requests to a local receiver. Each tenant has its own subscriptions, rate limit and backlog limit. By default, two dispatcher processes compete for a single scheduler lock.

**What happens if the receiver commits an order and the dispatcher crashes before reading the reply?** When the lease expires, the next scheduler can retry if the delivery still has time and claims remaining. The receiver recognizes the delivery ID and skips the duplicate update while its inbox record exists. In the [recorded crash test](experiments/results/verification/crash.json), two requests produced one business effect.

[Run locally](#run-locally) · [Inspect the results](#verification) · [Read the design](DESIGN.md) · [Run experiments](experiments/README.md) · [V5 release notes](FIXES.md)

## Architecture

```mermaid
flowchart TD
    P["Publisher"] -->|"Event and idempotency key"| A["FastAPI"]
    A -->|"Commit event and deliveries"| Q[("Sender database")]
    D["Active scheduler"] <-->|"Claim and settle"| Q
    S["Standby"] -->|"Try session lock"| Q
    D -->|"Submit"| W["HTTPX workers"]
    W -->|"Result"| D
    W -->|"Signed POST"| R["Receiver"]
    R -->|"Commit inbox key and effect"| I[("Receiver database")]
```

1. **Accept the event.** The [API](app/api.py) authenticates the tenant. [One transaction](app/intake.py) saves the original bytes, creates a delivery for every matching endpoint, reserves backlog space and spends one rate token. HTTP `202` means the sender committed this work. Delivery happens asynchronously.
2. **Claim and send.** The [scheduler](app/dispatcher.py) commits a numbered [lease and attempt](app/queue_store.py) before an [HTTP worker](app/worker.py) sends the request. No database transaction stays open during the HTTP call. The scheduler checks the claim number and lease before it records a result. A late reply cannot overwrite a newer claim.
3. **Handle retries.** The [receiver](receiver/app.py) verifies the signature and commits the inbox key and business effect together. The sender retries transient failures with capped exponential backoff and full jitter. A lost reply can leave a delivery marked `dead` even after the receiver committed its effect.

## Run locally

Use Docker Compose v2 with `--wait` support, Python 3.9+ and curl from the repository root. These commands work from an extracted source archive or a Git checkout. The [offline replay](experiments/README.md#replay-the-included-run) uses Python 3.12 and needs no running services.

### Start a fresh project

Start with an empty database and no `.local/` directory. The fixture creates private credentials for two tenants. Keep the same shell for the examples below. The startup command saves the Compose project name in `.local/project-name` for later use. If you already have data, use the [upgrade instructions](#existing-databases).

```sh
export COMPOSE_PROJECT_NAME="webhook-$(python3 -c 'import uuid; print(uuid.uuid4().hex[:12])')"
webhook_compose() {
  env -i HOME="$HOME" PATH="$PATH" COMPOSE_DISABLE_ENV_FILE=1 \
    COMPOSE_PROJECT_NAME="$COMPOSE_PROJECT_NAME" docker compose --env-file .local/compose.env "$@"
}
python3 -m scripts.local_fixture &&
  printf '%s\n' "$COMPOSE_PROJECT_NAME" > .local/project-name &&
  webhook_compose build api &&
  webhook_compose up -d --wait db &&
  webhook_compose run --rm bootstrap &&
  webhook_compose run --rm receiver-init &&
  webhook_compose up -d --wait api &&
  webhook_compose up -d --wait receiver &&
  webhook_compose up -d --wait --scale dispatcher=2 dispatcher
```

Compose assigns the API a free loopback port. Check the API database connection and the scheduler election separately.

```sh
API="http://$(webhook_compose port api 8000)"
curl -q --noproxy '*' -fsS "$API/readyz" && echo
curl -q --noproxy '*' -fsS "$API/dispatcherz" && echo
```

The two responses should report `ready` and `elected`. A newly started dispatcher may take a moment to acquire the lock.

### Publish an event

In the same shell, register one endpoint for tenant Alpha. The example sends the same order twice using the same key and request body.

```sh
API="http://$(webhook_compose port api 8000)"
TENANT=$(python3 -c 'import json; print(json.load(open(".local/config.json"))["tenants"][0]["id"])')
webhook_request() {
  python3 -c 'import json; print("Authorization: Bearer", json.load(open(".local/tokens.json"))["alpha"])' |
    curl -q --noproxy '*' -fsS -H @- -H 'Content-Type: application/json' "$@"
}
webhook_request "$API/v1/endpoints" \
  -d '{"url":"http://receiver:9000/hooks/'"$TENANT"'/orders","event_types":["order_created"]}'
webhook_publish() {
  webhook_request "$API/v1/events" -H 'Idempotency-Key: example-order-1' \
    -d '{"type":"order_created","order_id":101}'
}
RECEIPT=$(webhook_publish)
printf '%s\n' "$RECEIPT"
test -n "$RECEIPT" && test "$RECEIPT" = "$(webhook_publish)" && echo "Same receipt"
EVENT=$(printf '%s' "$RECEIPT" | python3 -c 'import json,sys; print(json.load(sys.stdin)["event_id"])')
webhook_request "$API/v1/events/$EVENT" | python3 -m json.tool
```

Look for `Same receipt`. Both publications return the same event ID and delivery IDs. If the state is `ready` or `leased`, repeat the last command. A successful delivery shows `state` equal to `succeeded` and receiver status `204`. Inspect the receiver with `webhook_compose logs receiver`.

| Request | What to expect |
|---|---|
| `POST /v1/endpoints` | Register a local receiver URL and immutable subscriptions. Registering the same URL twice returns `409`. |
| `POST /v1/events` | Supply an `Idempotency-Key` and a JSON object with a `type`. An accepted key with different bytes, including whitespace changes, returns `409`. An unmatched event returns `422`. |
| `GET /v1/events/{event_id}` | Inspect the full set of deliveries and their states. |
| `GET /v1/deliveries/{delivery_id}` | Inspect one delivery’s claim count, timestamps and last outcome. Unknown IDs and IDs belonging to another tenant return `404`. |

A tenant quota can return `429`. A full global backlog, a database timeout or an overloaded API can return `503`. For a retry, respect `Retry-After` and keep the original key and bytes.

### Run the tests

The suite uses the fixture and application image from startup. It provisions separate databases on the test PostgreSQL server.

```sh
webhook_compose --profile tools run --rm tests
```

### Stop and resume

Stop the demo and test services while keeping their database volumes.

```sh
webhook_compose --profile tools down
```

To resume in a new shell, define `webhook_compose` again using only the function above, then run the following commands from the same directory. Keep the original credentials.

```sh
export COMPOSE_PROJECT_NAME="$(cat .local/project-name)"
webhook_compose up -d --wait db &&
  webhook_compose up -d --wait api receiver &&
  webhook_compose up -d --wait --scale dispatcher=2 dispatcher
```

## Verification

The [included V5 run](experiments/results/verification/SUMMARY.md) covers ten experiment groups and 44 compressed traces. Each group ran once on native PostgreSQL 17.7. These observations illustrate behavior under specific faults and loads. A single run cannot establish a general speedup.

| Scenario | What the run recorded |
|---|---|
| [Blocked tenant](experiments/results/verification/admission-0-probe.json) | Beta committed while Alpha’s publisher waited on a locked tenant row. |
| [Crash after receiver commit](experiments/results/verification/crash.json) | Two claims and two verified arrivals produced one inbox key and one effect. |
| [Lost reply with one claim](experiments/results/verification/dead-with-effect.json) | The sender recorded `dead`. The receiver had already committed one effect. |
| [Database session loss](experiments/results/verification/failover-0-session_loss.json) | The old and replacement calls overlapped. The receiver applied the effect once. |
| [High limits](experiments/results/verification/overload-0-free.json) vs. [bounded backlog](experiments/results/verification/overload-0-bounded.json) | With 276 offers in each run, the sampled peak fell from 97 to 18. The bounded run accepted 194 offers and rejected 82. |
| [Circuit off](experiments/results/verification/circuits-0-off.json) vs. [on](experiments/results/verification/circuits-0-on.json) | During the outage, verified `503` responses fell from 156 to 12. Recovery detection took 1.05 s with the breaker enabled and 0.11 s with it disabled. |

[Replay the stored observations](experiments/README.md#replay-the-included-run) or [run a fresh benchmark](experiments/README.md#reproduce-a-run). The [historical benchmark](experiments/README.md#benchmark-results) used an earlier implementation and a different workload.

## Scheduling and isolation

### Concurrent admission

Registration and publishing lock the authenticated tenant first. With the default two-tenant fixture, any one tenant can occupy at most 15 of 16 request slots for writes and 3 of 4 database connections for writes. This leaves capacity for a second tenant. Multiple busy tenants, reads or a locked global counter can still stall requests.

A publication reserves one slot per matching destination and updates the global counter last. Delayed retries and leases keep their slots until a terminal transition releases them. See [lock ordering and recovery](DESIGN.md#backlog-and-rate-limits) and the [concurrent admission experiment](experiments/README.md#concurrent-admission).

### Automatic dispatcher failover

The Compose service runs two replicas by default. `GET /readyz` checks API database readiness. `GET /dispatcherz` separately reports an elected scheduler (200) or no owner (503). A session can hold a lock while stalled, so monitor attempt progress too. Check `webhook_compose logs dispatcher` for `scheduler_promoted` and `scheduler_waiting` with distinct PostgreSQL backend PIDs. The standby polls for the lock without sending HTTP. When PostgreSQL releases the lock, the standby takes over automatically with fresh circuit state and a fresh fair-scheduling cursor.

Live inherited leases reserve worker, tenant and endpoint capacity until expiry. The new scheduler can use spare slots immediately. A full pool must wait for capacity even if the former process was killed. Lost sessions can leave old HTTP calls running past expiry, so requests from different processes can overlap.

When one dispatcher exits, restore the spare with `webhook_compose up -d --wait --scale dispatcher=2 dispatcher` or use a process supervisor. A hung owner that retains its session prevents promotion. To compare scripted restart, process death and session loss in a disposable project, run `python3 experiments/run.py --experiment failover --mode quick`. See the [failover experiment](experiments/README.md#automatic-dispatcher-failover) for timing definitions and benchmark commands.

### Active tenant scheduling

With `SCHEDULING_POLICY=fair`, V5 asks PostgreSQL for the next eligible tenant in UUID order. It looks past the last committed tenant, then wraps through that tenant on a miss. Each priority level takes at most **two candidate SELECTs per selection**, or one with a fresh cursor. The oldest eligible delivery wins within the tenant, subject to the sibling preference below. FIFO remains the default. This policy works with the V4 schema.

The `ready_tenant` index matches the usual ordering. Candidate searches use the statement start time. The lease update rechecks the current database clock. A delayed or blocked backlog can still require substantial scanning. Roster parameters, lease accounting, sweeps and sorting also cost time. Run `python3 experiments/run.py --experiment active_tenants --mode quick` to exercise sparse, idle, delayed and dense queues. See the [algorithm](DESIGN.md#active-tenant-selection) and [matched snapshot instructions](experiments/README.md#active-tenant-scheduling) for query counts and plan interpretation.

### Dynamic capacity borrowing

FIFO and static caps remain the defaults. To let a lone busy endpoint use all eight workers, run this in the same shell after startup.

```sh
env -i HOME="$HOME" PATH="$PATH" COMPOSE_DISABLE_ENV_FILE=1 \
  COMPOSE_PROJECT_NAME="$COMPOSE_PROJECT_NAME" \
  SCHEDULING_POLICY=fair WORKERS=8 TENANT_CONCURRENCY=8 ENDPOINT_CONCURRENCY=8 \
  TENANT_SOFT_CONCURRENCY=2 ENDPOINT_SOFT_CONCURRENCY=2 \
  docker compose --env-file .local/compose.env up -d --wait --scale dispatcher=2 dispatcher
```

Each optional soft limit defaults to its hard ceiling. Use positive integers up to that ceiling. A lower soft limit requires fair scheduling. Setting either hard ceiling to four limits a lone endpoint to four calls.

When a slot opens, the scheduler favors tenants below their soft limit, then endpoints below theirs. A tenant bypassed for eight starts in this example gets first-pass priority. Busy calls keep their slots until they finish. Returning work can wait longer than with a restrictive hard cap. Soft limits reserve no capacity and guarantee no fixed split. See the [selection rules](DESIGN.md#dynamic-capacity-borrowing) and [matched fair trials](experiments/README.md#dynamic-capacity-borrowing).

## Existing databases

V3, V4 and V5 identify database and application versions. Both migration scripts are in [the SQL directory](sql). Choose the procedure for the database you already operate.

### Update an existing V4 or V5 project

Keep the original project name, volumes and private `.local/` files. Use the same `webhook_compose` helper and settings as before. Skip fixture generation and bootstrap. V5 works with the existing schema. The optional [index upgrade](sql/upgrade_v5_indexes.sql) gives existing databases the same sweep indexes as a new installation. Take a backup before maintenance.

```sh
webhook_compose build api &&
  webhook_compose up -d --wait db &&
  webhook_compose stop api dispatcher &&
  webhook_compose exec -T db psql -U sender -d sender -v ON_ERROR_STOP=1 < sql/upgrade_v5_indexes.sql &&
  webhook_compose up -d --wait api receiver &&
  webhook_compose up -d --wait --scale dispatcher=2 dispatcher
```

If a command fails, inspect the failure before restarting writers. Existing fixtures can enable the new receiver roster check by setting `RECEIVER_TENANT_IDS` in `.local/compose.env` to the comma-separated public tenant UUIDs from the configuration. New fixtures include this setting. The dispatcher always checks the roster.

### Upgrade an existing V3 project

Use this checkout with the existing V3 project name, credentials and volume. Skip the fresh project setup. The `webhook_compose` helper above uses `env -i`, which clears shell overrides. If you set V3 quotas, retry or lease limits, borrowing or circuit settings in the shell, include those same assignments in the helper before `docker compose` for the restart.

Stop every sender writer, including both dispatcher replicas, and keep them stopped until the [one-time upgrade](sql/upgrade_v4.sql) commits. The script runs as the sender database owner and checks the backfill against ready and leased deliveries. It requires the V3 runtime role. Bootstrap still refuses populated databases.

```sh
webhook_compose build api &&
  webhook_compose up -d --wait db &&
  webhook_compose stop api dispatcher &&
  webhook_compose exec -T db psql -U sender -d sender -v ON_ERROR_STOP=1 < sql/upgrade_v4.sql &&
  webhook_compose exec -T db psql -U sender -d sender -v ON_ERROR_STOP=1 < sql/upgrade_v5_indexes.sql &&
  webhook_compose up -d --wait api receiver &&
  webhook_compose up -d --wait --scale dispatcher=2 dispatcher
```

On a script error, leave writers stopped and investigate. See the [verification query](DESIGN.md#offline-verification). The sender requires both counter columns for readiness. A V3 writer would invalidate the counts.

## Operating limits

- Destinations are restricted to the trusted Compose receiver. Deduplication covers its local transaction while inbox keys are retained. Delivery attempts can repeat, and external side effects have no exactly-once guarantee.
- Failover requires a live standby and a reachable PostgreSQL server that has released the original lock. There is no delivery ordering guarantee. Each process holds its local calls against concurrency caps until it observes their results.
- A claim can be spent before sending. Retry budgets and start deadlines are finite. HTTP timeouts apply to individual operations, so total request duration can be longer.
- One hot tenant still serializes its own requests. All successful new publications and terminal deliveries contend for the global row through commit. The scheduler still searches for eligible and expired work. Attempt and inbox history grow without pruning.

See [design and failure handling](DESIGN.md) for transaction boundaries, retry policy and defaults, and [experiments](experiments/README.md) for workloads, measurements and earlier results.
