# Measured experiment results

Nearest-rank percentiles (`sorted[ceil(p*n)-1]`); seconds throughout. Success-only latency is event acceptance → durable success. First-claim wait starts at acceptance; release-wait starts at the common dispatcher release. Throughput is successes / (last cohort terminal time − release). Warmups are excluded. Dead and unresolved counts are always reported. Samples of due-queue age/backlog are observational; transaction tests prove hard limits.

Trials use seed 20261202 + trial index by default; paired arms alternate order. Quick samples have weak p99 estimates; benchmark defaults collect 1,000 healthy completions per arm. These are local container measurements, not capacity guarantees.

| Trial | Tenant | Accepted / success / dead / unresolved | p50 / p95 / p99 latency | p95 release wait | Success/s | Claims / receiver requests | Peak workers |
|---|---|---|---|---|---|---|---|
| capacity | alpha | 1000 / 1000 / 0 / 0 | 11.110 / 18.067 / 18.656 | 17.084 | 55.43 | 1000 / 1000 | 4 |
| circuits-0-false | alpha | 2000 / 2000 / 0 / 0 | 31.429 / 55.339 / 56.824 | 39.434 | 40.55 | 2240 / 2240 | 8 |
| circuits-0-false | beta | 1000 / 1000 / 0 / 0 | 45.381 / 45.419 / 45.427 | 44.153 | 22.56 | 1000 / 1000 | 8 |
| circuits-0-true | alpha | 2000 / 2000 / 0 / 0 | 32.825 / 49.608 / 51.090 | 45.691 | 41.53 | 2011 / 2011 | 8 |
| circuits-0-true | beta | 1000 / 1000 / 0 / 0 | 4.251 / 4.458 / 4.469 | 3.511 | 274.06 | 1000 / 1000 | 8 |
| circuits-1-false | alpha | 2000 / 2000 / 0 / 0 | 31.277 / 55.567 / 57.081 | 40.342 | 39.86 | 2240 / 2240 | 8 |
| circuits-1-false | beta | 1000 / 1000 / 0 / 0 | 45.833 / 45.905 / 45.910 | 45.012 | 22.15 | 1000 / 1000 | 8 |
| circuits-1-true | alpha | 2000 / 2000 / 0 / 0 | 33.092 / 49.875 / 51.380 | 46.195 | 41.21 | 2010 / 2010 | 8 |
| circuits-1-true | beta | 1000 / 1000 / 0 / 0 | 4.214 / 4.563 / 4.588 | 3.651 | 262.56 | 1000 / 1000 | 8 |
| circuits-2-false | alpha | 2000 / 2000 / 0 / 0 | 31.290 / 55.716 / 57.233 | 40.023 | 39.79 | 2241 / 2241 | 8 |
| circuits-2-false | beta | 1000 / 1000 / 0 / 0 | 45.738 / 45.883 / 45.890 | 44.957 | 22.17 | 1000 / 1000 | 8 |
| circuits-2-true | alpha | 2000 / 2000 / 0 / 0 | 33.669 / 50.559 / 52.059 | 46.532 | 40.76 | 2012 / 2012 | 8 |
| circuits-2-true | beta | 1000 / 1000 / 0 / 0 | 3.664 / 3.705 / 3.724 | 2.809 | 336.67 | 1000 / 1000 | 8 |
| crash | alpha | 1 / 1 / 0 / 0 | 2.766 / 2.766 / 2.766 | 0.004 | 0.49 | 2 / 2 | 1 |
| duplicate | alpha | 1 / 1 / 0 / 0 | 5.827 / 5.827 / 5.827 | 0.016 | 0.20 | 2 / 2 | 1 |
| overload | alpha | 240 / 240 / 0 / 0 | 0.310 / 0.532 / 0.550 | 11.054 | 20.04 | 240 / 240 | 4 |
| overload | beta | 238 / 238 / 0 / 0 | 0.294 / 0.535 / 0.546 | 11.155 | 19.81 | 238 / 238 | 4 |
| rate-limit | alpha | 3 / 3 / 0 / 0 | 1.891 / 1.891 / 1.891 | 0.011 | 149.53 | 3 / 3 | 3 |
| scheduling-0-baseline | beta | 1000 / 1000 / 0 / 0 | 3.220 / 3.345 / 3.353 | 2.479 | 382.76 | 1000 / 1000 | 8 |
| scheduling-0-fair | alpha | 2000 / 2000 / 0 / 0 | 15.090 / 20.786 / 21.295 | 17.418 | 109.21 | 2000 / 2000 | 8 |
| scheduling-0-fair | beta | 1000 / 1000 / 0 / 0 | 6.790 / 10.117 / 10.411 | 9.248 | 102.68 | 1000 / 1000 | 8 |
| scheduling-0-fifo | alpha | 2000 / 2000 / 0 / 0 | 13.793 / 19.564 / 20.072 | 16.274 | 116.20 | 2000 / 2000 | 8 |
| scheduling-0-fifo | beta | 1000 / 1000 / 0 / 0 | 20.364 / 20.517 / 20.529 | 19.681 | 50.46 | 1000 / 1000 | 8 |
| scheduling-1-baseline | beta | 1000 / 1000 / 0 / 0 | 3.133 / 3.176 / 3.180 | 2.299 | 412.19 | 1000 / 1000 | 8 |
| scheduling-1-fair | alpha | 2000 / 2000 / 0 / 0 | 17.040 / 22.480 / 22.907 | 18.306 | 103.95 | 2000 / 2000 | 8 |
| scheduling-1-fair | beta | 1000 / 1000 / 0 / 0 | 8.036 / 11.422 / 11.711 | 10.032 | 94.95 | 1000 / 1000 | 8 |
| scheduling-1-fifo | alpha | 2000 / 2000 / 0 / 0 | 14.318 / 20.015 / 20.517 | 16.535 | 114.62 | 2000 / 2000 | 8 |
| scheduling-1-fifo | beta | 1000 / 1000 / 0 / 0 | 20.726 / 21.020 / 21.057 | 20.129 | 49.26 | 1000 / 1000 | 8 |
| scheduling-2-baseline | beta | 1000 / 1000 / 0 / 0 | 3.350 / 3.421 / 3.426 | 2.531 | 374.62 | 1000 / 1000 | 8 |
| scheduling-2-fair | alpha | 2000 / 2000 / 0 / 0 | 15.545 / 21.170 / 21.709 | 17.766 | 106.75 | 2000 / 2000 | 8 |
| scheduling-2-fair | beta | 1000 / 1000 / 0 / 0 | 6.863 / 10.398 / 10.693 | 9.507 | 99.96 | 1000 / 1000 | 8 |
| scheduling-2-fifo | alpha | 2000 / 2000 / 0 / 0 | 14.269 / 19.884 / 20.384 | 16.447 | 115.31 | 2000 / 2000 | 8 |
| scheduling-2-fifo | beta | 1000 / 1000 / 0 / 0 | 20.752 / 20.783 / 20.790 | 19.854 | 50.05 | 1000 / 1000 | 8 |

## Median and range across trials

Each cell is median [minimum, maximum]. These are trial summaries, not confidence intervals.

| Arm | Tenant | p50 latency | p95 latency | p99 latency | Success/s |
|---|---|---|---|---|---|
| circuits False | alpha | 31.290 [31.277, 31.429] | 55.567 [55.339, 55.716] | 57.081 [56.824, 57.233] | 39.862 [39.789, 40.554] |
| circuits False | beta | 45.738 [45.381, 45.833] | 45.883 [45.419, 45.905] | 45.890 [45.427, 45.910] | 22.169 [22.145, 22.564] |
| circuits True | alpha | 33.092 [32.825, 33.669] | 49.875 [49.608, 50.559] | 51.380 [51.090, 52.059] | 41.214 [40.761, 41.526] |
| circuits True | beta | 4.214 [3.664, 4.251] | 4.458 [3.705, 4.563] | 4.469 [3.724, 4.588] | 274.064 [262.562, 336.665] |
| scheduling baseline | beta | 3.220 [3.133, 3.350] | 3.345 [3.176, 3.421] | 3.353 [3.180, 3.426] | 382.756 [374.615, 412.189] |
| scheduling fair | alpha | 15.545 [15.090, 17.040] | 21.170 [20.786, 22.480] | 21.709 [21.295, 22.907] | 106.754 [103.953, 109.211] |
| scheduling fair | beta | 6.863 [6.790, 8.036] | 10.398 [10.117, 11.422] | 10.693 [10.411, 11.711] | 99.961 [94.947, 102.684] |
| scheduling fifo | alpha | 14.269 [13.793, 14.318] | 19.884 [19.564, 20.015] | 20.384 [20.072, 20.517] | 115.310 [114.624, 116.196] |
| scheduling fifo | beta | 20.726 [20.364, 20.752] | 20.783 [20.517, 21.020] | 20.790 [20.529, 21.057] | 50.054 [49.256, 50.455] |

## Paired comparisons

- Scheduling trial 0: Beta p95 20.517 → 10.117s (50.7% lower).
- Scheduling trial 1: Beta p95 21.020 → 11.422s (45.7% lower).
- Scheduling trial 2: Beta p95 20.783 → 10.398s (50.0% lower).
- Paired Beta p95 reduction: median 50.0%, range 45.7–50.7%.
- Circuit trial 0: outage arrivals 240 → 11; healthy p95 45.419 → 4.458s; resume after recovery 0.208 → 1.654s.
  Enabled transitions: `{'circuit_opened': 1, 'circuit_probe_started': 3, 'circuit_reopened': 2, 'circuit_closed': 1}`. Cooldown and single-probe trace checks passed.
- Circuit trial 1: outage arrivals 240 → 10; healthy p95 45.905 → 4.563s; resume after recovery 0.317 → 1.675s.
  Enabled transitions: `{'circuit_opened': 1, 'circuit_probe_started': 3, 'circuit_reopened': 2, 'circuit_closed': 1}`. Cooldown and single-probe trace checks passed.
- Circuit trial 2: outage arrivals 241 → 12; healthy p95 45.883 → 3.705s; resume after recovery 0.156 → 1.655s.
  Enabled transitions: `{'circuit_opened': 1, 'circuit_probe_started': 3, 'circuit_reopened': 2, 'circuit_closed': 1}`. Cooldown and single-probe trace checks passed.
- Outage arrival reduction: median 95.4%, range 95.0–95.8%.

SIGKILL recovery: same delivery ID, generation 1 → 2, 1.974s restart-to-success; 0.027s expiry-to-reclaim. One receiver business effect.

Lost response: actual six-second post-commit response delay exceeded the five-second read timeout; timeout → retry → success, two verified arrivals and one inbox/business effect. Receiver deduplication protects local effects within retained identity scope; this is not universal exactly-once delivery.

Measured capacity 55.43/s; peak global backlog 30/30, peak workers 4/4; drain 0.135s (includes dispatcher shutdown; upper bound). Admission counts: `{'202:accepted': 478, '503:global_backlog': 185}`.

| Stage | Offered/s | Accepted/s | Success/s | Responses |
|---|---|---|---|---|
| normal | 27.50 | 27.50 | 27.25 | {'202:accepted': 110} |
| overload | 110.75 | 64.50 | 57.25 | {'202:accepted': 258, '503:global_backlog': 185} |
| recovery | 27.50 | 27.50 | 34.75 | {'202:accepted': 110} |

## Evidence and limits

Each trial JSON contains configuration, durability settings, sample counts, queue observations and relevant timelines. The adjacent gzip CSV contains every cohort delivery, including its state and claim count; offer CSVs retain every scheduled offer and rejection. `host.json` records the source commit/dirty state and host/container resources. Scheduling JSON includes EXPLAIN (ANALYZE, BUFFERS).

Fair scheduling distributes new opportunities and cannot preempt active HTTP requests. Circuit state is local to one dispatcher; cooldown saves failed work but delays recovery detection. Receiver arrival logs are verified requests; outbound-call instrumentation is a sender observation, and a claim alone proves neither. Receiver business totals include the two healthy warmups in circuit trials.

The full suite separately exercises real PostgreSQL generation fencing, pre-send crash exhaustion, atomic admission races, replay, deadline behavior, non-destructive migration, and expired-but-running worker accounting. A dispatcher kill alone is not evidence of stale-result fencing.
