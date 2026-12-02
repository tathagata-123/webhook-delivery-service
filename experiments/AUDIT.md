# Correctness coverage

The tests use disposable PostgreSQL databases and real HTTP receivers. This matrix maps correctness guarantees to their implementation and verification.

| Guarantee | Implementation | Tests and experiments |
|---|---|---|
| Authentication, foreign IDs, bounded raw JSON | `api.authenticate`, `read_object`, `AdmissionLimit` | `test_api`, `test_intake` tenant namespaces, chunked/oversize bodies, finite admission and pool rejection |
| Idempotent, atomic event/fan-out acceptance | `intake.publish`, guard; unique keys and composite FKs | Parallel duplicate bodies, final-slot contention, injected fan-out/debit rollback, frozen receipts |
| Token correctness and hard backlog limits | `intake.admission` using post-lock DB time | Fractional refill, backward clock, burst, leased/delayed backlog, guard waiter, intake/replay final-slot races; live overload/rate probe |
| Subscription matching and migration | `register_endpoint`, `publish`, subscription SQL | Exact/wildcard routing, no duplicate destinations, tenant isolation, no-match rollback, matched fan-out quotas, registration race, legacy receipt preservation and failed/repeated migration rollback |
| Single scheduler and bounded physical work | `open_scheduler`, `Dispatcher.step/run` | Advisory lock exclusivity, all caps, blocked-old-endpoint filtering, active ID exclusion, expired-but-running futures, graceful shutdown and DB failure |
| Durable claims and fenced results | `claim_one`, `settle`, `finish_locked`, `sweep` | Two-session claim race; real PG generation 1→expiry→generation 2→rejected old settlement; expired/lock-wait finalizers; atomic attempt rollback; SIGKILL experiment |
| Unsent or uncertain claims | Commit before submission; no send after uncertain commit | Pre-send final-claim exhaustion, submit failure, uncertain COMMIT acknowledgement, startup inherited lease drain |
| Retry/deadline/replay semantics | `policy`, `intake.replay` | Status classification, jitter bounds, HTTP dates/huge Retry-After, start deadlines, exhaustion, operator authorization, duplicate replay and stale old-run results |
| Circuit isolation and single probe | `CircuitBreaker`, dispatcher filters | Both policies, open/cooldown, drain-before-probe, all probe outcomes, stale settlement, fatal commit, replay while open, restart reset; matched real HTTP experiment |
| Receiver signature and local effects | `verify`, `receive`, separate DB roles | Tampered bytes/identity/timestamps/duplicate headers rejected before arrival; concurrent duplicates; rollback then retry; lost response; role isolation |
| SQL and connection discipline | Explicit short transactions, bounded pools, static queries/quoted DDL | Schema constraints/indexes, durability assertions, idle scheduler while HTTP runs, no receiver idle transaction during delayed errors, repeated restricted-role provisioning |

## Retained verification

The [benchmark test log](results/benchmark/tests.txt) and [quick test log](results/quick/tests.txt) each record **252 passing tests**, with no failures or skips. The suite covers transaction races, rollback, stale ownership, physical worker limits and migration preservation; sampled experiment peaks alone do not establish those invariants.

The [startup record](results/startup-verification.json) covers fresh bootstrap, repeated restricted-role initialization, documented Compose startup, API and metrics commands, and subscription migration. [Raw-data reconciliation](results/verification.json) records independent checks of 40,483 benchmark and 3,642 quick-mode delivery rows. Subscription and circuit-breaker demo output is retained alongside each campaign.

The receiver's delayed-error regression verifies a real HTTP timeout without an open transaction or committed business effect, followed by recovery. The concurrent-metrics regression checks that every emitted record remains complete JSON. Experiments also reconcile sender observations with durable claims and receiver arrivals.

See [methodology and reproduction commands](README.md), [benchmark results](results/benchmark/SUMMARY.md) and [quick results](results/quick/SUMMARY.md). These local results do not establish distributed or production-scale behavior.
