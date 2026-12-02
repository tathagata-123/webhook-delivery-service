# Experiment methodology

Run from the repository root with Docker Compose v2 and host Python 3. The host launcher uses only the standard library; the pinned application image supplies experiment dependencies.

```sh
python3 experiments/run.py --mode quick --output experiments/results/reproduce-quick
python3 experiments/run.py --mode benchmark --output experiments/results/reproduce-benchmark
python3 experiments/run.py --experiment crash --output experiments/results/reproduce-crash
python3 experiments/run.py --experiment duplicate --output experiments/results/reproduce-duplicate
python3 experiments/run.py --experiment scheduling --mode benchmark --output experiments/results/reproduce-scheduling
python3 experiments/run.py --experiment overload --output experiments/results/reproduce-overload
python3 experiments/run.py --experiment circuits --mode benchmark --output experiments/results/reproduce-circuits
python3 experiments/run.py --experiment verification --output experiments/results/reproduce-demo
```

Each output directory must be new. `--seed` defaults to 20261202; `--trials` to 3. Quick comparative cohorts contain 180 noisy/60 healthy deliveries; benchmark cohorts contain 2,000/1,000. Override with `--noisy` and `--healthy`. `--stage-seconds` defaults to 4, `--outage-seconds` to 5, trial drain timeout to 180 seconds, overall timeout to 1,800 seconds. CLI bounds prevent accidental unbounded runs.

The random Compose project has an exclusive named PostgreSQL volume, no host ports, a 2 CPU/1 GiB database limit and 4 CPU/2 GiB lab limit. Each arm creates new UUID-named sender and receiver databases, provisions the existing restricted runtime roles, starts real API/receiver/dispatcher processes and drops only its own databases after shutdown. Private fixture files live on container tmpfs. The launcher removes only its random project/volume in `finally`. Existing developer databases, volumes and `.local` files are never reset. If a host is forcibly powered off, inspect Docker projects named `webhook-exp-*` before manually removing an abandoned experiment project.

`run.py` owns environment/process lifetimes and scenarios. `workload.py` generates fixed-size seeded payloads, bounded API offers and a seeded instance of the existing `Dispatcher`. `report.py` captures database observations and generates Markdown from raw observations. No scheduling, retry or admission policy is reimplemented in experiments.

## Scenarios

| Scenario | Configuration and verification |
|---|---|
| Crash | One worker, 2-second lease, circuits disabled. One-shot post-commit receiver gate; query committed lease/identity; SIGKILL only dispatcher; release gate; restart and recover. Same ID, higher generation, success, two arrivals and one effect. JSON includes crash/restart/lease/reclaim/success timestamps. |
| Lost response | One worker, 15-second lease, circuits disabled. Receiver commits then delays its first response headers six seconds, exceeding the real five-second HTTP read timeout. Retry sends the same ID; timeout then success, two verified arrivals, one inbox key and effect. |
| Scheduling | Three paired trials plus healthy-only baselines. Alpha preloaded before Beta; same payload sequence/seed, fan-out one, eight workers and nonbinding tenant/endpoint caps of eight. Alpha headers take 60 ms, Beta 5 ms; circuits off. Alternate FIFO/fair arm order. |
| Overload | Estimate capacity from a saturated healthy queue at four workers/60 ms receiver delay. Independent traffic stages offer 0.5×/2×/0.5× that estimate, then drain. Fan-out one, token rate/burst 100,000; tenant backlog 20, global 30. Eight API clients, at most 16 pending submissions. Separate 1-token/s, burst-two scenario proves rate rejection and refill. |
| Circuits | Three paired enabled/disabled arms, alternating order. Healthy warmup, then identical noisy-first preloaded cohorts. Fixed outage while processing; unhealthy 503 headers take 150 ms, healthy headers 5 ms. Replenish the existing bounded 32-status fault script before depletion, then restore. Eight workers/caps, FIFO, threshold 3, cooldown 2 seconds, max 100 claims, 300-second run lifetime. Trace checks forbid cooldown claims and additional HALF_OPEN claims. |

Except the crash lease/worker override and the explicitly documented overload settings, the lab uses a 15-second lease, retry full jitter with base 0.1 second and cap 1 second, 10 ms poll, 100 claims/run, and a 300-second start horizon. Each publication is 256 bytes and has one destination; the tiny rate probe uses `{}`. Actual complete configuration, quotas, Python/PostgreSQL versions and durability settings appear in every trial JSON. `host.json` records host hardware, source commit and dirty status. Normal application defaults remain unchanged.

Benchmark p99 has 1,000 healthy completions **per arm and trial**; quick p99 has only 60 and is weak. Three trials are a small local sample even at benchmark size. Receiver delays, persistence, host contention, SQL/HTTP overhead and sequential preloading all affect measured latency. There is no universal throughput guarantee.

## Definitions and evidence

- **End-to-end latency:** event acceptance to recorded successful delivery, only for successes. Dead and unresolved counts are shown alongside it.
- **First-claim wait:** event acceptance to the first committed claim. **Release wait:** first claim minus common dispatcher release, avoiding different preload durations when comparing scheduling opportunities.
- **Throughput:** successful cohort deliveries divided by last cohort terminal timestamp minus dispatcher release. It includes drain; stage throughput counts successes within the stage interval.
- **Observed request amplification:** verified receiver arrivals divided by distinct accepted cohort deliveries. **Claim amplification:** committed claims divided by that cohort count.
- **Percentiles:** nearest rank, `sorted(values)[ceil(p*n)-1]`. Summaries retain individual trials and paired median/range; there is no averaging of p99 into a stronger statistical guarantee.
- **Backlog and oldest due age:** sampled about every 100 ms. Due age considers ready, due, unexpired rows within claim budget, including rows temporarily excluded by physical caps or circuits. It is not remote receiver latency.
- **Worker occupancy:** dispatcher future-map events, including expired-but-running calls. This is distinct from SQL leased counts. The JSON samples contain both.

A claim is not proof of a send. Outbound-call instrumentation is a sender-side observation immediately before `send_once`; verified receiver arrivals are independent evidence. Receiver inbox/business records prove committed local effects. The crash and lost-response JSON retain both timelines; comparative cohorts retain compact delivery-level CSV plus aggregate observations. No arbitrary response bodies, secrets or payload dumps are retained.

Hard limits rely on transaction-level tests, not sampled peaks: final-slot intake races, replay/intake contention, rollback during fan-out/debit, capped scheduling and expired future accounting. The experiment also reconciles every accepted event/destination against final database rows; rejections create no partial work. Tests separately cover non-destructive subscription migration, no-match atomic rejection, frozen receipts, tenant isolation and legacy publishing. Existing subscription and circuit demonstrations are reused by `--experiment verification`.

The scheduling JSON contains `EXPLAIN (ANALYZE, BUFFERS)` for the principal FIFO claim-selection query on a populated isolated queue. It locks a candidate inside the diagnostic transaction but does not claim or mutate it. Runtime fair scheduling adds its tenant filter; the query plan is a representative local observation, not a claim that every scheduler query uses an identical plan.

## Interpretation

Fair scheduling grants new opportunities; it cannot preempt active HTTP work. Inspect Alpha as well as Beta, baseline as well as mixed load, acceptance-relative latency as well as release wait, and whole-cohort throughput. Report small or adverse differences.

A circuit may reduce failed requests while delaying detection of a recovered endpoint and increasing its delivery delay. Existing in-flight calls finish; their completions do not close an already OPEN circuit. A successful probe restores normal work. State resets after restart. Deadline/replay behavior remains covered by existing focused tests; no endpoint availability guarantee follows from these measurements.

The cooperating receiver's transactional inbox prevents duplicate local business effects within retained delivery-identity scope. This is **not** universal end-to-end exactly-once delivery. Separate PostgreSQL fencing tests, not the SIGKILL alone, demonstrate rejection of stale ownership.

## Retained campaigns and verification

- [Benchmark](results/benchmark/SUMMARY.md): all five experiments, three paired comparative trials, 1,000 healthy completions per arm/trial; 40,483 cohort deliveries reconciled.
- [Quick mode](results/quick/SUMMARY.md): the small, reproducible demonstration workloads, with weak p99 estimates explicitly labeled.
- [Startup verification](results/startup-verification.json): original Compose setup, fresh bootstrap/refusal, repeated role initialization, HTTP examples, metrics, enabled circuits, full tests and subscription migration in a temporary repository copy. Only the project name and host port differed from the README commands.

Raw CSVs are gzip-compressed without dropping rows. For example:

```sh
gzip -dc experiments/results/benchmark/scheduling-0-fifo.csv.gz | head -5
python3 experiments/report.py experiments/results/benchmark
```

The original benchmark's drain measurement includes dispatcher shutdown and is an upper bound on the final queue-draining period. The final quick runner also records the exact last-terminal minus drain-start duration. Quick results additionally retain per-tenant peak outbound worker observations; benchmark worker peaks refer to the dispatcher future map, with per-tenant leased samples available in JSON. Original benchmark CSV observations are unchanged by subsequent report formatting/compression.
