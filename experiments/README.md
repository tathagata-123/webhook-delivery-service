# Reproducing the six evaluations

Run **`phase09-XOefOlkH`** measured clean revision `aafde80e8f2d4ebc0af7f85cc37039a3bbebb2b3`, tree `bb97579ee3145f23b9a7fb14b9087436509cb1dc`. The [project overview](../README.md) reports local outcomes. The evidence directory is external to Git. Filenames here are relative to that campaign.

## Run from the repository root

Use host Python 3.9+ and a local Docker Compose v2+ engine. For the exact revision use a clean checkout at the measured SHA. No installed database or existing fixture is needed. Create a fresh, Docker-shareable output root. Keep the printed path. Never reuse an output folder.

```sh
ROOT=$(mktemp -d /tmp/webhook-evaluation-XXXXXXXX)
ROOT=$(cd "$ROOT" && pwd -P)
printf '%s\n' "$ROOT"
python3 experiments/run.py --experiment all --mode quick --trials 1 --seed 20261202 --output "$ROOT/quick"
python3 experiments/run.py --experiment all --mode benchmark --trials 3 --seed 20261202 --timeout 7200 --output "$ROOT/benchmark"
```

To evaluate a group independently, use its own fresh path. These are full benchmark settings. The ingestion and crash scenarios execute once per invocation. Trial count controls comparative arms.

```sh
python3 experiments/run.py --experiment ingestion --mode benchmark --trials 3 --seed 20261202 --timeout 7200 --output "$ROOT/ingestion"
python3 experiments/run.py --experiment crash --mode benchmark --trials 3 --seed 20261202 --timeout 7200 --output "$ROOT/crash"
python3 experiments/run.py --experiment scheduling --mode benchmark --trials 3 --seed 20261202 --timeout 7200 --output "$ROOT/scheduling"
python3 experiments/run.py --experiment overload --mode benchmark --trials 3 --seed 20261202 --timeout 7200 --output "$ROOT/overload"
python3 experiments/run.py --experiment isolation --mode benchmark --trials 3 --seed 20261202 --timeout 7200 --output "$ROOT/isolation"
python3 experiments/run.py --experiment circuits --mode benchmark --trials 3 --seed 20261202 --timeout 7200 --output "$ROOT/circuits"
```

[The launcher](run.py) creates a random Compose project, a unique lab image tag, private PostgreSQL volume and tmpfs credentials. It publishes no ports. A new sender/receiver database pair with restricted runtime roles is provisioned per lab trial. The API, receiver and dispatcher are separate processes. The dispatcher uses its own advisory-lock session. The observer configures faults through SQL. The launcher tears down its project and tag. Keep logs and any partial files on failure. The lab timeout defaults to 1,800 seconds, with a maximum of 7,200. Each drain has its own 180-second limit and the child process stop wait is 12 seconds.

## Campaign record

- **`quick/`** exercised all groups. One pair per comparison is a functional check only.
- **`benchmark/`** stopped in `Lab.stop` after the first free overload arm. Its 626 deliveries had succeeded and the last pending count was zero, but the dispatcher exceeded the 12-second shutdown wait. There is no final dispatcher completion record or bounded partner. The cause remains unknown. See `benchmark.log`, `benchmark/overload-0-free.failure.json` and `benchmark/overload-0-free.raw.json.gz`. The entire attempt is excluded from the reported comparisons.
- **`benchmark-repeat/`** used the same clean source, parameters and full workloads in a fresh project. The only command change was `--output "$ROOT/benchmark-repeat"`. It completed all six groups and 15 matched pairs.
- See `execute.log`, `repeat.log`, `startup.log`, `config/`, `measured-files.json` and `raw.sha256`. Verify from the evidence root with `shasum -a 256 -c raw.sha256`. Its SHA-256 is `b25d09e9a31a5d76aaa2c971fd8c43866f2f08b892b47ee9ebbcb571b83cd31d`. The external `recompute.py` independently joined raw records, reconstructed schedules and verified the metrics and differences without importing the runner.

Docker Desktop on Apple M4 with 10 logical CPUs and 16 GiB host RAM. Lab limits were 4 CPUs and 2 GiB, PostgreSQL 2 CPUs and 1 GiB. See `limits-repeat.log` and `host.json` in the run directory. Python 3.12.12, [pinned dependencies](../requirements.txt), PostgreSQL 17.7, fsync, synchronous commit, full-page writes and checksums enabled. No warm-up. Readiness precedes release. Every receiver starts empty.

[Workload generation](workload.py) uses 256-byte typed JSON, one destination per event in the lab, seeded payloads and retry jitter. Quick preloads 48 slow then 16 healthy events. Benchmark preloads 240 then 80. Each pair uses the same seed in both arms, starting at 20261202 and adding the trial index. The three orders are baseline first, comparison first, baseline first. UUIDs, calibration rates, OS timing, preload duration and completion order can vary.

Lab defaults are FIFO, eight workers, both concurrency caps eight, circuits disabled, threshold four, cooldown one second, lease 15 seconds, 20 claims, start horizon 300 seconds, retry base/cap 0.1/1 second and poll 10 ms. Tenant rate, burst, tenant backlog and global backlog are 100,000 unless changed below. Focused pytest fixtures have their own small quotas. See `sender` → `dispatcher_ready.settings`, `quotas` and `faults` for each arm.

## Six questions and their evidence

Bare trial filenames below refer to `benchmark-repeat/`. Trial indices run from 0 to 2. Braces list the arm names to substitute, for example `scheduling-1-fair.raw.json.gz`.

### 1. Does one key admit a complete fan-out?

[Two requests](../tests/test_intake.py) wait on the same guard from distinct PostgreSQL backends. Compare identical bytes with a trailing-newline difference. Match each 202 receipt to the event digest, ordered delivery IDs and exact plus wildcard endpoints. Check the 409 conflict, excluded nonmatch, later subscription and single debit. Inject failure before inserting a second delivery and after updating the token balance. Neither case should leave any event, delivery or quota change. [Routing](../tests/test_subscriptions.py) also checks four event types, eight deliveries and exact stored bytes. See `ingestion.txt` and the eight snapshots in `ingestion.jsonl`.

### 2. What survives a dispatcher crash?

One worker, two-second lease. Block the first reply after the receiver commits. Join `before_kill`, `committed`, `attempts`, `arrivals`, `inbox` and `business` in `crash.raw.json.gz`. Verify SIGKILL exit, gate release, restart, expiry, reclaim and one mutation for a stable identity. `lost-reply.raw.json.gz` and `dead-with-effect.raw.json.gz` configure a six-second first post-commit delay against a five-second read timeout. Only the sender's elapsed call is observed. The exhausted-budget case permits one claim with a one-second lease. The stale result must leave the already dead state intact.

### 3. Does Beta wait behind Alpha?

`scheduling-{trial}-{fifo,fair}.raw.json.gz` uses Alpha and Beta header delays of 60 and 5 ms. Leave both caps at eight. Compare each tenant's time to first selection, p95 first-claim wait, p95 success latency and whole-window throughput. [Held futures](../tests/test_scheduling.py) also exercise wrap, skipping idle tenants and retries.

### 4. What does the service refuse under load?

`capacity-{trial}.raw.json.gz` measures 64 preloaded jobs with four workers and 60 ms delay. The pair replays one relative-time plan at 0.5×, 2× and 0.5× that rate for four seconds each in benchmark mode, two in quick. Round the offer count down in each stage. Tenants alternate except for 4:1 Alpha skew in the middle. Eight publishers allow 16 pending requests. Compare `overload-{trial}-{free,bounded}.raw.json.gz` with nonbinding limits versus 12 outstanding per tenant and 18 globally. Tokens stay nonbinding. Compare offered work and rejection reasons first. Admission changes which events can contribute to accepted-work latency.

Use `overload.jsonl` for the simultaneous last-slot races. In `bucket.raw.json.gz`, two tokens and one token/s isolate rate admission. Compare `last_refill` and `token_balance` through exhaustion, rejection, an unchanged duplicate receipt and refill. The duplicate 202 adds no logical event.

### 5. Can a slow destination occupy every slot?

With FIFO and the same 60/5 ms delays, reduce one cap from eight to two. `tenant-{trial}-{free,capped}.raw.json.gz` separates slow Alpha from healthy Beta. `endpoint-{trial}-{free,capped}.raw.json.gz` puts both endpoints under Alpha and measures `alpha.fast` separately. Compare healthy p95, total throughput and busy and idle slot-seconds. `isolation.txt` records [expiry cases](../tests/test_dispatcher.py) under both policies with and without spare endpoint capacity. Expiry cannot release an occupied future or allow its delivery ID to overlap.

### 6. What does an outage cost?

`circuits-{trial}-{off,on}.raw.json.gz` compares an uninterrupted 2.5-second pre-business Alpha outage with the breaker disabled and enabled. Both arms use 100/5 ms header delays. PostgreSQL sets `outage_start` at release. Use `outage_start ≤ decided_at < outage_end` for verified 503s, before the header delay. Check actual call durations separately. Observe the threshold, older settlements, complete drain and one probe per cooldown. The [dispatcher cases](../tests/test_dispatcher.py) in `circuits.txt` cover old results, failed submission, stale probes and uncertain commits.

## Reconciled results

These figures use **only `benchmark-repeat/`**. The 37 raw lab files contain 11,199 logical deliveries including calibration and fault cases. There were 11,198 successes, one intentional dead delivery and no censored cases. There were 11,761 claims, 11,761 call starts, 11,760 worker results and 11,761 verified arrivals. The killed worker returned no result. The receiver committed 11,199 inbox keys and 11,199 effects. These inventory counts are not a pooled performance estimate.

The duplicate race returned 202/202 for matching bytes and 202/409 for differing bytes. Each admitted one event, two destinations and one debit. Both injected failures left zero rows and unchanged balances. In the crash case, delivery `b7d03174-f441-420f-8f3a-01a04bb6fdb4` reached the post-commit gate under claim 1. The dispatcher exited with −9 before gate release. Claim 2 started 0.033843 s after lease expiry and succeeded 1.262507 s after the restart release. Two verified arrivals, one inbox key, one effect. The lost-reply and exhausted-budget calls timed out after 5.012 and 5.010 s respectively. Only the former retried.

Each row gives the median of three trial values per arm. The final column summarizes **within-pair** differences, so it can differ from subtraction of the displayed medians. Time is in seconds, rates in successes/s and occupancy in slot-seconds. See `pairs.json` for both arms and `benchmark-repeat-recomputed.json` at the campaign root for first selections, additional rates, slot integrals and per-pair percentages.

| Comparison and metric | Baseline | Comparison | Median difference [min, max] |
|---|---:|---:|---:|
| FIFO → fair, Alpha first claim from release | 0.0087 | 0.0139 | −0.0004 [−0.0021, +0.0113] |
| Beta first claim from release | 2.102 | 0.011 | −2.094 [−2.097, −2.046] |
| Alpha p95 first-claim wait from release | 1.976 | 1.997 | −0.006 [−0.025, +0.086] |
| Beta p95 first-claim wait from release | 2.291 | 0.720 | −1.571 [−1.584, −1.503] |
| Alpha success p95 from acceptance | 3.002 | 3.018 | +0.046 [−0.040, +0.055] |
| Beta success p95 from acceptance | 3.048 | 1.496 | −1.543 [−1.611, −1.533] |
| Scheduling throughput | 138.58 | 147.78 | +7.85 [+5.61, +9.85] |
| Free → bounded, sampled peak | 193 | 18 | −175 [−194, −166] |
| Accepted offers | 637 | 456 | −181 [−193, −177] |
| Final drain | 1.551 | 0.087 | −1.471 [−1.866, −1.346] |
| Overload throughput | 47.18 | 37.90 | −9.28 [−9.44, −8.57] |
| Tenant cap 8 → 2, Beta success p95 | 2.989 | 1.149 | −1.839 [−1.859, −1.786] |
| Tenant cap busy slots | 16.89 | 18.50 | +1.58 [+1.32, +1.76] |
| Tenant cap idle slots | 1.35 | 56.18 | +54.98 [+53.91, +55.04] |
| Tenant cap throughput | 140.35 | 34.29 | −105.50 [−108.90, −105.19] |
| Endpoint cap 8 → 2, Alpha fast success p95 | 2.997 | 1.149 | −1.848 [−1.882, −1.827] |
| Endpoint cap busy slots | 17.01 | 18.32 | +1.24 [+1.10, +1.38] |
| Endpoint cap idle slots | 1.31 | 55.65 | +54.24 [+53.66, +54.39] |
| Endpoint cap throughput | 139.83 | 34.61 | −104.79 [−105.70, −103.85] |
| Breaker off → on, verified outage 503s | 176 | 13 | −163 [−165, −158] |
| Failed arrivals per logical Alpha delivery | 0.733 | 0.054 | −0.679 [−0.688, −0.658] |
| Beta success p95 | 4.425 | 1.028 | −3.397 [−3.406, −3.396] |
| Alpha success p95 | 7.159 | 8.221 | +1.062 [+0.624, +1.249] |
| Detection after cutoff | 0.163 | 1.016 | +0.858 [+0.814, +0.891] |
| Circuit throughput | 51.06 | 45.23 | −5.45 [−5.96, −5.41] |

**Scheduling and caps.** All 320 deliveries succeeded per arm. Beta’s paired latency reduction under fair selection had median 50.8% and range 50.3–52.2%. Alpha’s change varied in sign. The common-window Alpha and Beta rates went from 103.94 and 34.65 to 110.84 and 36.94 respectively. Under either cap comparison only four of eight workers were ever occupied simultaneously in the capped arms. Once healthy work finished, the slow backlog could use only two. With the endpoint cap the slow sibling’s median p95 rose from 2.93 to 9.66 s.

**Overload.** Calibrations yielded 55.97, 53.16 and 52.61/s. Both arms sent every offer. Free accepted all. Bounded rejected only during the middle stage. All accepted deliveries succeeded. Both arms peaked at four workers. Median busy time changed from 43.19 to 30.64 slot-seconds and idle time from 10.82 to 17.52. No free arm returned to its pre-overload peak of two through the last offer, so a paired recovery gain is undefined. The bucket probe observed 1.060482 s of refill and no duplicate debit.

| Trial | Offered per arm | Bounded accepted | Tenant 429 | Global 503 | Sampled peak free → bounded | Bounded recovery |
|---|---:|---:|---:|---:|---:|---:|
| 0 | 669 | 476 | 164 | 29 | 212 → 18 | 0.465 s |
| 1 | 637 | 456 | 165 | 16 | 193 → 18 | 0.377 s |
| 2 | 630 | 453 | 161 | 16 | 184 → 18 | 0.418 s |

**Circuits.** Each arm completed 240 Alpha and 80 Beta deliveries. Distinct Alpha IDs hit were 176 → 11, 171 → 13 and 176 → 13. Each hit ID had one outage failure here. The reduction in verified failures per logical Alpha delivery was 92.6% by median paired ratio (92.4–93.8%). The dispatcher started 6.2–14.0 ms after SQL release. Median measured call durations by arm were 104–106 ms for Alpha and 8–9 ms for Beta, including HTTP and receiver processing. Each enabled arm ignored 5–7 older settlements while OPEN and issued three sequential probes, one after each cooldown and drain. The third closed the circuit in 115–121 ms. This spared healthy traffic while delaying recovery detection and lowering whole-window throughput. Three pairs describe this local workload only.

## Reading raw data

Each completed lab case has a compressed `.raw.json.gz` observation written before validation and a derived `.json` summary. Focused tests emit `.txt` and selected snapshots emit `.jsonl`. [The reporter](report.py) writes `pairs.json` and `SUMMARY.md` after the groups complete.

| Fields | Interpretation |
|---|---|
| `offers`, `events`, `deliveries` | A plan entry has tenant, key, number, kind and, for live traffic, stage and relative `due_s`. A sent request adds digest, `sent`, `ended`, HTTP status, reason and receipt. A driver miss has `missed_at`. Join the receipt's event ID to stored bytes/digest and acceptance time, then endpoint and delivery IDs. |
| `attempts`, `sender` | One row per committed claim, keyed by delivery ID and claim number. Compare `claim`, future add/remove, `outbound_call`, `outbound_result`, `settlement`, `stale_settlement` and `expiry`. Calls may be fewer than claims. A killed worker may have no result. |
| `receiver`, `arrivals`, `inbox`, `business` | Join by endpoint and delivery ID. Verified decisions count requests including duplicates and outage failures. No claim number crosses the wire. Successful inbox insertion contributes one committed effect, reconciled by endpoint from an empty database. |
| `n`, `success`, `dead`, `censored`, `unclaimed` | Logical deliveries by cohort. Ready and leased at cutoff are censored. Unclaimed counts can overlap other states. P95 uses sorted rank `ceil(0.95 × n)` within one arm and cohort, with only successful deliveries for completion latencies. |
| `wait_p95`, `release_wait_p95`, `latency_p95`, `completion_p95` | Time to first claim from acceptance or release respectively, then time to successful terminal write from acceptance or release. Acceptance includes preload waiting. Release measures scheduling after readiness. |
| `measurement_s`, `throughput` | Successful deliveries divided by the common window from SQL release or live start through the last terminal write across both tenants, including drain. Incomplete windows have no throughput. |
| `slot_window_s`, `*.slot_s`, `idle_slot_s` | Integrate pending futures from monotonic `start_mono` to last removal or expiry. Truncate killed work at `exit_mono`. Sum endpoint busy time once. Idle time equals workers times window minus busy time. Queue leases can differ from occupied slots. |
| `samples`, `peak_backlog`, `recovery_s`, `drain_s` | Samples roughly every 50 ms count ready plus leased, globally and per tenant. Peaks are lower bounds. Recovery starts at overload end and requires staying at or below that arm's pre-overload maximum through the last offer. Missing means unobserved. Drain runs from last actual publisher start to scheduler completion. |
| `outage_503`, `distinct_hit`, `amplification` | Verified Alpha failures in the SQL interval, unique delivery IDs among them, and failures divided by **all** logical Alpha deliveries, including those suppressed throughout the outage. |
| `release_lag_s`, `detection_s`, `probe_closure_s` | Database time from release to dispatcher trigger, then separately from outage cutoff to first successful post-cutoff Alpha settlement with committed history. Attempt `finished_at` is a pre-commit proxy. Probe duration uses monotonic HALF_OPEN to CLOSED transitions. |

Require identical ordered offers, digests, relative due times, sent flags, seeds, delays, quotas and effective settings outside the intended change. Compare the same baseline and comparison roles even when execution reverses. Compute comparison minus baseline per pair, then median and observed range of paired differences. A relative reduction is `100 × (baseline − comparison) / baseline` only for a positive baseline. Require three complete matched pairs with alternating order for a comparative claim. An absent value is never zero. Do not pool trials or infer an effect from differing workloads, missing evidence or a failed correctness check.

The archived [quick](results/quick/host.json) and [benchmark](results/benchmark/host.json) records both identify dirty revision `1303268`. They used different cohorts, fault schedules and recovery timing. [Historical audit notes](AUDIT.md) identify the old artifacts. Neither campaign contributes measurements here.
