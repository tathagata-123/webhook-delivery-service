# Webhook delivery experiments

The [project overview](../README.md) reports one local benchmark of clean revision `ba0809e5e12a6d1594095047c81ea758ebc06b42`, tree `4ee13c4b753033a064ef5ec301d1bd4a4d28b75f`. Both sides of each comparison used this source. The [older results in Git](#historical-results) used different source revisions.

## Reproduce a run

Use Python 3.9+, Git and Docker Compose v2+ at the repository root. To reproduce the measured code, use a clean checkout of the revision above. Each invocation needs a new absolute output path accessible to Docker. Quick mode checks functionality. Benchmark mode runs three matched trials per policy.

```sh
ROOT=$(mktemp -d /tmp/webhook-evaluation-XXXXXXXX)
ROOT=$(cd "$ROOT" && pwd -P)
printf '%s\n' "$ROOT"
python3 experiments/run.py --experiment all --mode quick --trials 1 --seed 20261202 --output "$ROOT/quick"
python3 experiments/run.py --experiment all --mode benchmark --trials 3 --seed 20261202 --timeout 7200 --output "$ROOT/benchmark"
```

For one group, replace `all` with `ingestion`, `crash`, `scheduling`, `overload`, `isolation` or `circuits` and change the output path. Ingestion and crash run once per invocation.

[The launcher](run.py) provisions a private Compose project with a dedicated image tag, PostgreSQL volume and temporary credentials. It publishes no ports. Each lab case starts separate API, receiver and dispatcher processes against fresh sender and receiver databases. The dispatcher holds its own advisory lock. The lab configures receiver faults through SQL. Project teardown leaves the output files on the host.

The lab timeout defaults to 1,800 seconds and permits up to 7,200. Each drain has a 180-second limit. Each child has 12 seconds to exit. A failed run can leave partial traces and diagnostics.

## Benchmark conditions

The benchmark completed in 286 seconds with 39 focused test cases, 37 lab traces and 15 matched pairs. The original 84 outputs are archived separately from this repository. The SHA-256 of their `raw.sha256` manifest is `5de95ee8611b1d457332987e6214e7acd88dfa5d10b550e3c6b3f57a1ad6efa7`. New runs record the source commit, working tree status, options and host in `host.json`.

- **Host.** Docker Desktop on Apple M4, 10 logical CPUs and 16 GiB RAM. The lab had 4 CPUs and 2 GiB, PostgreSQL 2 CPUs and 1 GiB. Python 3.12.12 used the [pinned dependencies](../requirements.txt). PostgreSQL 17.7 ran with fsync, synchronous commit, full-page writes and checksums enabled.
- **Workload.** [The generator](workload.py) uses 256-byte typed JSON, one destination per lab event and seeded payloads and retry jitter. Preloaded comparisons queue 240 slow then 80 healthy events (48 and 16 in quick mode). Release follows readiness with no warm-up. Timing, UUIDs, calibration and completion order can vary.
- **Defaults.** FIFO, eight workers, both concurrency caps eight, circuits disabled, threshold four, cooldown one second, lease 15 seconds, 20 claims, start horizon 300 seconds, retry base/cap 0.1/1 second and poll interval 10 ms. Rate, burst and both backlog limits are 100,000 unless specified. Focused tests use their own quotas.
- **Pairing.** Both arms use seed 20261202 plus the trial index. The baseline runs first in trials 0 and 2, second in trial 1. Ordered offers, payload digests, relative due times, sent flags, delays, quotas and settings must match outside the policy under test. Only complete pairs with valid traces contribute to the comparison.

## Workloads

### 1. Atomic fan-out

[Concurrent publishers](../tests/test_intake.py) wait on the same admission guard in separate database sessions. They submit identical bodies or bodies differing by a trailing newline. The tests check receipt ordering, exact and wildcard routing, later subscription changes and the token debit. Two failures interrupt fan-out before the second delivery and after the debit. [Routing tests](../tests/test_subscriptions.py) also check stored bytes for four event types and eight deliveries. See `ingestion.txt` and the eight snapshots in `ingestion.jsonl`.

### 2. Crash recovery and lost replies

In `crash.raw.json.gz`, one worker holds a two-second lease. The receiver gates the reply after commit. The lab kills the dispatcher, releases the gate and restarts the dispatcher. Compare `before_kill` and `committed` with the attempt, inbox and business records for that delivery.

In `lost-reply.raw.json.gz` and `dead-with-effect.raw.json.gz`, the receiver delays the first reply for six seconds after commit. The sender has a five-second read timeout. The latter case allows only one claim with a one-second lease, so the late result must leave the terminal state intact.

### 3. Tenant scheduling

`scheduling-{trial}-{fifo,fair}.raw.json.gz` compares FIFO with round-robin. Alpha and Beta delay headers by 60 and 5 ms respectively. Both caps stay at eight. Compare first selection, p95 claim wait, success latency and throughput. [Scheduling tests](../tests/test_scheduling.py) cover wraparound, idle tenants and retries.

### 4. Overload and rate limits

`capacity-{trial}.raw.json.gz` measures 64 preloaded jobs with four workers and a 60 ms delay. Each `overload-{trial}-{free,bounded}.raw.json.gz` pair replays one schedule at 0.5×, 2× and 0.5× that rate for four seconds per stage (two in quick mode). Each stage rounds the offer count down. Tenants alternate except for a 4:1 Alpha skew during overload. Eight publishers allow 16 pending requests.

The bounded arm limits outstanding deliveries to 12 per tenant and 18 globally. Both limits are nonbinding in the free arm. Rate tokens stay nonbinding. Compare refusals alongside latency because admission changes which events reach the queue.

`overload.jsonl` records simultaneous last-slot races. `bucket.raw.json.gz` isolates rate admission with a two-token burst and one token/s refill. It records the balance and refill time through exhaustion, rejection, a duplicate 202 and refill.

### 5. Slow destinations

With FIFO and 60/5 ms delays, reduce one cap from eight to two. `tenant-{trial}-{free,capped}.raw.json.gz` separates slow Alpha from healthy Beta. `endpoint-{trial}-{free,capped}.raw.json.gz` puts both endpoints under Alpha and measures `alpha.fast` separately. [Expiry tests](../tests/test_dispatcher.py) in `isolation.txt` check that an expired lease cannot free a running worker or permit overlapping calls for the same delivery.

### 6. Endpoint outage

`circuits-{trial}-{off,on}.raw.json.gz` compares the breaker disabled and enabled during a 2.5-second Alpha outage. Both arms delay headers by 100 ms for Alpha and 5 ms for Beta. PostgreSQL sets `outage_start` at release. Verified 503s use `outage_start ≤ decided_at < outage_end`, before business processing and header delay. The [dispatcher tests](../tests/test_dispatcher.py) in `circuits.txt` cover older results, submission failures, stale probes and uncertain commits.

## Benchmark results

All 11,606 planned offers reached the API. Publishers received 11,094 HTTP 202s including one duplicate, 469 HTTP 429s and 43 HTTP 503s. The outage counts below measure a separate stream of requests from dispatcher to receiver.

Of 11,093 logical deliveries, 11,092 succeeded and the one-claim case ended dead. None were censored or unclaimed. The 37 traces recorded 11,647 claims, 11,647 outbound calls, 11,646 worker results and 11,647 verified arrivals. The killed worker never returned a result. The receiver committed 11,093 inbox keys and 11,093 effects.

**Admission.** The duplicate race returned 202/202 for matching bytes and 202/409 for differing bytes. Each race admitted one event, two destinations and one debit. Both injected failures left zero event and delivery rows and unchanged balances.

**Recovery.** The dispatcher exited with SIGKILL before the receiver released the first reply. Claim 2 for the same delivery started 0.030787 s after lease expiry and succeeded 1.653779 s after restart release. Two verified arrivals produced one inbox key and one effect. The sender timed out after 5.004 s in each delayed-reply case. Only the case with remaining budget retried.

### Policy comparisons

Each arm shows the median of three trials. The last column shows the median and range of **within-pair** differences (comparison minus baseline). These can differ from the difference of the displayed medians. Percentage reductions use `100 × (baseline − comparison) / baseline` within each pair with a positive baseline. Times are seconds and throughput is successes/s. Values are rounded once after aggregation. Individual arms are in `pairs.json`.

| Comparison and metric | Baseline | Comparison | Median difference [min, max] |
|---|---:|---:|---:|
| FIFO → fair, Alpha first claim from release | 0.0133 | 0.0037 | −0.0098 [−0.0102, −0.0053] |
| Beta first claim from release | 2.074 | 0.002 | −2.072 [−2.113, −2.048] |
| Alpha p95 first-claim wait from release | 1.944 | 1.916 | +0.004 [−0.061, +0.007] |
| Beta p95 first-claim wait from release | 2.187 | 0.655 | −1.533 [−1.558, −1.482] |
| Alpha success p95 from acceptance | 2.466 | 2.438 | +0.012 [−0.076, +0.019] |
| Beta success p95 from acceptance | 2.562 | 1.032 | −1.530 [−1.578, −1.468] |
| Scheduling throughput | 145.55 | 152.78 | +6.26 [+2.92, +9.40] |
| Free → bounded, sampled peak | 181 | 18 | −163 [−168, −162] |
| Accepted offers | 624 | 453 | −171 [−171, −169] |
| Last offer start to final future removal or expiry | 1.348 | 0.086 | −1.261 [−1.370, −1.162] |
| Overload throughput | 46.57 | 37.61 | −9.20 [−9.64, −8.91] |
| Tenant cap 8 → 2, Beta success p95 | 2.563 | 0.702 | −1.860 [−1.906, −1.853] |
| Tenant cap busy slot-seconds | 16.52 | 17.81 | +1.30 [+1.29, +1.34] |
| Tenant cap idle slot-seconds | 1.19 | 54.75 | +53.64 [+53.50, +53.68] |
| Tenant cap throughput | 144.67 | 35.29 | −109.35 [−110.25, −108.89] |
| Endpoint cap 8 → 2, Alpha fast success p95 | 2.542 | 0.692 | −1.850 [−1.860, −1.846] |
| Endpoint cap busy slot-seconds | 16.47 | 17.87 | +1.38 [+1.27, +1.40] |
| Endpoint cap idle slot-seconds | 1.01 | 54.78 | +53.71 [+53.62, +54.05] |
| Endpoint cap throughput | 146.91 | 35.23 | −111.78 [−112.03, −108.84] |
| Breaker off → on, verified outage 503s | 176 | 10 | −166 [−166, −156] |
| Failed arrivals per logical Alpha delivery | 0.733 | 0.042 | −0.692 [−0.692, −0.650] |
| Beta success p95 | 4.041 | 0.601 | −3.450 [−3.460, −3.440] |
| Alpha success p95 | 6.671 | 7.530 | +0.859 [+0.727, +1.002] |
| Detection after cutoff | 0.193 | 1.005 | +0.808 [+0.799, +0.900] |
| Circuit throughput | 51.08 | 44.31 | −6.77 [−7.71, −5.69] |

**Scheduling and caps.** All 320 deliveries succeeded in each arm. Beta’s paired p95 reduction with fair selection had a median of 59.7% and a range of 58.7–60.7%. Alpha’s change varied in sign. Common-window Alpha and Beta rates went from 109.16 and 36.39 to 114.59 and 38.20 successes/s respectively. Both cap comparisons peaked at four of eight workers in the capped arms. Once healthy work finished, only two workers could serve the slow backlog. The endpoint cap raised the slow sibling’s median p95 from 2.45 to 9.07 s.

**Overload.** Calibrations yielded 51.45, 52.03 and 52.11 successes/s. The free arm had nonbinding limits and accepted every offer. The bounded arms refused a median 171 offers. All refusals occurred during the middle stage except one global 503 on the first offer of the final stage in trial 1. All accepted deliveries succeeded. Both arms peaked at four workers. Median busy time changed from 42.10 to 30.56 slot-seconds and idle time from 11.06 to 17.63. In all three free arms, the sampled backlog failed to return to two or fewer outstanding deliveries and stay there through the last offer. A paired recovery gain is undefined. The bucket check observed 1.061583 s of refill and no duplicate debit.

| Trial | Offered per arm | Bounded accepted | Tenant 429 | Global 503 | Sampled peak free → bounded | Bounded recovery |
|---|---:|---:|---:|---:|---:|---:|
| 0 | 615 | 446 | 157 | 12 | 180 → 18 | 0.467 s |
| 1 | 624 | 453 | 155 | 16 | 181 → 18 | 0.500 s |
| 2 | 624 | 453 | 156 | 15 | 186 → 18 | 0.576 s |

Sample starts were at least 50 ms apart. Arm medians ranged from 74.0 to 76.9 ms, with a maximum gap of 112.9 ms. Sampled peaks are lower bounds. From the last actual publisher start, median time to the final future removal or expiry was **1.348 → 0.086 s**. To the later `dispatcher_done` marker it was **1.374 → 0.128 s**. Neither measures child process exit.

**Circuits.** Each arm completed 240 Alpha and 80 Beta deliveries. Distinct Alpha IDs hit were 176 → 10, 176 → 10 and 168 → 12. Each hit ID had one outage failure. The median paired reduction in verified failures per logical Alpha delivery was 94.3% (92.9–94.3%). The dispatcher observed release 9.6–14.6 ms after the SQL timestamp. Median call times by arm were 104–107 ms for Alpha and 7 ms for Beta, including HTTP and receiver processing. Each enabled arm ignored 4–6 older settlements while OPEN. After cooldown and drain it issued one probe at a time, returning 503, 503 and 204. The last probe closed the circuit in 115–121 ms. The breaker reduced failed traffic and Beta latency while delaying recovery detection and lowering throughput.

### Scheduler checks

All 37 final dispatcher stops completed within 12 seconds. Each trace recorded `dispatcher_done` with zero pending futures and a separate `stopped` timestamp after child exit. All 11,647 calls followed registration, including nine probes after the transition to HALF_OPEN. The preloaded scheduling, cap and calibration traces confirmed 5,952 selections of the oldest eligible delivery.

Separate fault tests exercised [SIGTERM during idle polling](../tests/test_dispatcher.py) and [thread startup failure after enqueue](../tests/test_receiver.py). Each idle child exited with code 0 and released the advisory lock. In the submission test the registered worker returned 204. The rejected probe produced zero arrivals, inbox rows or effects. Its circuit stayed OPEN and its first claim remained leased for recovery.

These tests cover specific interleavings. In-flight HTTP and polling can delay shutdown. Three local trials per policy cannot establish production capacity or isolate the performance impact of scheduler changes.

## Reading raw data

Each completed lab case has a compressed `.raw.json.gz` observation written before validation and a derived `.json` summary. Focused tests emit `.txt` and selected snapshots emit `.jsonl`. [The reporter](report.py) writes `pairs.json` and `SUMMARY.md` after the groups complete.

| Fields | Interpretation |
|---|---|
| `offers`, `events`, `deliveries` | A plan entry has tenant, key, number, kind and, for live traffic, stage and relative `due_s`. A sent request adds digest, `sent`, `ended`, HTTP status, reason and receipt. A driver miss has `missed_at`. Join the receipt's event ID to stored bytes/digest and acceptance time, then endpoint and delivery IDs. |
| `attempts`, `sender` | One row per committed claim, keyed by delivery ID and claim number. Compare `claim`, future add/remove, `outbound_call`, `outbound_result`, `settlement`, `stale_settlement` and `expiry`. Calls may be fewer than claims. A killed worker may have no result. |
| `receiver`, `arrivals`, `inbox`, `business` | Join by endpoint and delivery ID. Verified decisions count requests including duplicates and outage failures. No claim number crosses the wire. Successful inbox insertion contributes one committed effect, reconciled by endpoint from an empty database. |
| `n`, `success`, `dead`, `censored`, `unclaimed` | Logical deliveries by cohort. Ready and leased at cutoff are censored. Unclaimed counts can overlap other states. P95 uses sorted rank `ceil(0.95 × n)` within one arm and cohort, with only successful deliveries for completion latencies. |
| `wait_p95`, `release_wait_p95`, `latency_p95`, `completion_p95` | Time to first claim from acceptance or release respectively, then time to successful terminal write from acceptance or release. Acceptance includes preload waiting. Release measures scheduling after readiness. |
| `measurement_s`, `throughput` | Divide successful deliveries by the common window from SQL release to the last terminal write across all cohorts. This includes work finished after the last offer. Incomplete windows have no throughput. |
| `slot_window_s`, `*.slot_s`, `idle_slot_s` | Integrate pending futures from monotonic `start_mono` to last removal or expiry. Truncate killed work at `exit_mono`. Sum endpoint busy time once. Idle time equals workers times window minus busy time. Queue leases can differ from occupied slots. |
| `samples`, `peak_backlog`, `recovery_s`, `drain_s` | Samples count ready plus leased, globally and per tenant. Sample starts are at least 50 ms apart. Peaks are lower bounds. Recovery starts at overload end and ends at the first sample from which backlog stays at or below the arm’s pre-overload peak through the last offer. Missing means unobserved. `drain_s` is the nonnegative interval from the last actual publisher start to the last future removal or expiry, whichever is later. It excludes the later completion marker and process teardown. |
| `outage_503`, `distinct_hit`, `amplification` | Verified Alpha failures in the SQL interval, unique delivery IDs among them, and failures divided by **all** logical Alpha deliveries, including those suppressed throughout the outage. |
| `release_lag_s`, `detection_s`, `probe_closure_s` | Database time from release to dispatcher trigger, then separately from outage cutoff to first successful post-cutoff Alpha settlement with committed history. Attempt `finished_at` is a pre-commit proxy. Probe duration uses monotonic HALF_OPEN to CLOSED transitions. |

## Historical results

### Earlier scheduler benchmark

An earlier benchmark measured clean revision `aafde80e8f2d4ebc0af7f85cc37039a3bbebb2b3`. Its initial invocation exceeded the 12-second dispatcher exit wait in `overload-0-free`. All 626 deliveries had succeeded and no futures remained, but there was no `dispatcher_done` record or bounded partner. The cause remains unknown because no child stack was captured. The entire invocation was excluded.

The repeat on unchanged source completed all 15 pairs. The medians below come only from that repeat. Revision `8717ca82ff0885e30cbfeeadefbd110a1c56112f` contains the original report. The separate 152-file manifest covers both invocations and a quick check (SHA-256 `b25d09e9a31a5d76aaa2c971fd8c43866f2f08b892b47ee9ebbcb571b83cd31d`).

| Comparison | Historical median |
|---|---:|
| FIFO → fair, Beta success p95 | 3.048 → 1.496 s |
| Free → bounded, sampled backlog peak | 193 → 18 |
| Tenant cap 8 → 2, Beta success p95 | 2.989 → 1.149 s |
| Endpoint cap 8 → 2, fast sibling success p95 | 2.997 → 1.149 s |
| Breaker off → on, verified outage 503s per 240 Alpha deliveries | 176 → 13 |

Two corrections apply to the original report. Fair Alpha throughput rounds to **110.83 successes/s** from 240 / 2.165383. Median time from the last publisher start to final future removal or expiry was **1.551 → 0.087 s**. Time to `dispatcher_done` was **1.585 → 0.122 s**. Neither interval measures process exit.

### Archived runs in Git

The [quick summary](results/quick/SUMMARY.md) and [benchmark summary](results/benchmark/SUMMARY.md) describe an older implementation. Both [quick](results/quick/host.json) and [benchmark](results/benchmark/host.json) host records identify `130326831371eb10ce8972b8d29d714ca881a925` with `dirty: true`, so the commit alone cannot reconstruct the exact code. The original CSVs, JSON, summaries and transcripts retain their historical test counts, workloads and timing definitions. Neither archive contributes to the benchmark above.
