# Correctness coverage

The tests use disposable PostgreSQL databases and real HTTP receivers. This matrix maps correctness guarantees to their implementation and verification.

| Guarantee | Implementation | Tests and experiments |
|---|---|---|
| Authentication, foreign IDs, bounded raw JSON | `api.authenticate`, `read_object`, `AdmissionLimit` | `test_api`, `test_intake` tenant namespaces, chunked/oversize bodies, finite admission and pool rejection |
| Idempotent, atomic event/fan-out acceptance | `intake.publish`, guard; unique keys and composite FKs | Parallel duplicate bodies, final-slot contention, injected fan-out/debit rollback, frozen receipts |
| Token correctness and hard backlog limits | `intake.admission` using post-lock DB time | Fractional refill, backward clock, burst, leased/delayed backlog, guard waiter, final-slot publication races; live overload/rate probe |
| Subscription matching | `create_endpoint`, `publish`, subscription SQL | Exact/wildcard routing, no duplicate destinations, tenant isolation, no-match rollback, matched fan-out quotas, endpoint cap and publication races, frozen receipts and runtime mutation denials |
| Single scheduler and bounded physical work | `open_scheduler`, `Dispatcher.step/run` | Advisory lock exclusivity, all caps, blocked-old-endpoint filtering, active ID exclusion, expired-but-running futures, graceful shutdown and DB failure |
| Durable claims and atomic settlement | `claim_one`, `settle`, `finish`, `sweep` | Independent live claims, exact expiry and stale-result rejection after reclaim, clock changes before writes, suppressed insert and missing open history rollback, bounded sweep, SIGKILL experiment |
| Unsent or uncertain claims | Commit before submission, no send after uncertain commit | Pre-send final-claim exhaustion, failed probe submission with drain, uncertain COMMIT acknowledgement, unrelated progress during live inherited leases |
| Retry budgets and terminal states | `policy`, `queue_store.settle`, `queue_store.sweep` | Mock HTTP statuses and transport errors, ignored remote hints, jitter bounds, exact deadline, exhaustion and terminal finality |
| Circuit isolation and single probe | `CircuitBreaker`, dispatcher filters | Both policies, open/cooldown, drain-before-probe, all probe outcomes, stale settlement, fatal commit, new delivery while open, restart reset; matched real HTTP experiment |
| Receiver signature and local effects | `verify`, `receive`, separate DB roles | Tampered paths, bytes, identities, timestamps and duplicate headers rejected before arrival, concurrent duplicates, constraint failure then retry, pre-accept 503, lost response, crash recovery and role isolation |
| SQL and connection discipline | Explicit short transactions, bounded pools, static queries/quoted DDL | State constraints, composite foreign keys, cross-database connection denials, durability assertions, idle scheduler while HTTP runs, no receiver idle transaction during delayed errors, repeated restricted-role provisioning |

## Archived verification

The [benchmark test log](results/benchmark/tests.txt) and [quick test log](results/quick/tests.txt) each record **252 passing tests**, with no failures or skips. These logs describe the original campaigns. See [current suite instructions](../README.md) for the isolated Compose tests.

The [startup record](results/startup-verification.json) covers fresh bootstrap, repeated restricted-role initialization, documented Compose startup, and API and metrics commands. [Raw-data reconciliation](results/verification.json) records independent checks of 40,483 benchmark and 3,642 quick-mode delivery rows.

The receiver's delayed-error regression verifies a real HTTP timeout without an open transaction or committed business effect, followed by recovery. The concurrent-metrics regression checks that every emitted record remains complete JSON. Experiments also reconcile sender observations with durable claims and receiver arrivals.

See [methodology and reproduction commands](README.md), [benchmark results](results/benchmark/SUMMARY.md) and [quick results](results/quick/SUMMARY.md). These local results do not establish distributed or production-scale behavior.
