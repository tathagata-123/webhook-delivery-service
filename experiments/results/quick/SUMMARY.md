# Measured experiment results

Nearest-rank percentiles (`sorted[ceil(p*n)-1]`); seconds throughout. Success-only latency is event acceptance → durable success. First-claim wait starts at acceptance; release-wait starts at the common dispatcher release. Throughput is successes / (last cohort terminal time − release). Warmups are excluded. Dead and unresolved counts are always reported. Samples of due-queue age/backlog are observational; transaction tests prove hard limits.

Trials use seed 20261202 + trial index by default; paired arms alternate order. Quick samples have weak p99 estimates; benchmark defaults collect 1,000 healthy completions per arm. These are local container measurements, not capacity guarantees.

| Trial | Tenant | Accepted / success / dead / unresolved | p50 / p95 / p99 latency | p95 release wait | Success/s | Claims / receiver requests | Peak workers |
|---|---|---|---|---|---|---|---|
| capacity | alpha | 100 / 100 / 0 / 0 | 1.820 / 2.549 / 2.607 | 1.693 | 54.67 | 100 / 100 | 4 |
| circuits-0-false | alpha | 180 / 180 / 0 / 0 | 8.015 / 9.855 / 9.997 | 3.542 | 20.35 | 402 / 402 | 8 |
| circuits-0-false | beta | 60 / 60 / 0 / 0 | 4.753 / 4.885 / 4.915 | 4.120 | 14.36 | 60 / 60 | 8 |
| circuits-0-true | alpha | 180 / 180 / 0 / 0 | 9.891 / 11.760 / 11.903 | 9.869 | 17.15 | 190 / 190 | 8 |
| circuits-0-true | beta | 60 / 60 / 0 / 0 | 1.157 / 1.166 / 1.171 | 0.323 | 171.53 | 60 / 60 | 8 |
| circuits-1-false | alpha | 180 / 180 / 0 / 0 | 8.208 / 10.229 / 10.350 | 3.495 | 20.20 | 392 / 392 | 8 |
| circuits-1-false | beta | 60 / 60 / 0 / 0 | 5.137 / 5.219 / 5.221 | 4.368 | 13.64 | 60 / 60 | 8 |
| circuits-1-true | alpha | 180 / 180 / 0 / 0 | 9.893 / 11.806 / 11.964 | 9.851 | 17.09 | 192 / 192 | 8 |
| circuits-1-true | beta | 60 / 60 / 0 / 0 | 1.144 / 1.148 / 1.150 | 0.318 | 177.76 | 60 / 60 | 8 |
| circuits-2-false | alpha | 180 / 180 / 0 / 0 | 8.273 / 10.224 / 10.379 | 3.543 | 20.06 | 416 / 416 | 8 |
| circuits-2-false | beta | 60 / 60 / 0 / 0 | 4.824 / 4.842 / 4.848 | 3.937 | 15.14 | 60 / 60 | 8 |
| circuits-2-true | alpha | 180 / 180 / 0 / 0 | 9.734 / 11.613 / 11.758 | 9.855 | 17.17 | 192 / 192 | 8 |
| circuits-2-true | beta | 60 / 60 / 0 / 0 | 1.105 / 1.118 / 1.121 | 0.336 | 168.23 | 60 / 60 | 8 |
| crash | alpha | 1 / 1 / 0 / 0 | 2.800 / 2.800 / 2.800 | 0.006 | 0.49 | 2 / 2 | 1 |
| duplicate | alpha | 1 / 1 / 0 / 0 | 5.875 / 5.875 / 5.875 | 0.015 | 0.20 | 2 / 2 | 1 |
| overload | alpha | 237 / 237 / 0 / 0 | 0.301 / 0.531 / 0.550 | 11.129 | 19.76 | 237 / 237 | 4 |
| overload | beta | 240 / 240 / 0 / 0 | 0.296 / 0.530 / 0.552 | 11.091 | 19.96 | 240 / 240 | 4 |
| rate-limit | alpha | 3 / 3 / 0 / 0 | 2.049 / 2.049 / 2.049 | 0.019 | 99.30 | 3 / 3 | 3 |
| scheduling-0-baseline | beta | 60 / 60 / 0 / 0 | 0.923 / 0.932 / 0.933 | 0.173 | 320.44 | 60 / 60 | 8 |
| scheduling-0-fair | alpha | 180 / 180 / 0 / 0 | 1.962 / 2.471 / 2.522 | 1.516 | 108.93 | 180 / 180 | 8 |
| scheduling-0-fair | beta | 60 / 60 / 0 / 0 | 1.080 / 1.320 / 1.342 | 0.564 | 99.74 | 60 / 60 | 8 |
| scheduling-0-fifo | alpha | 180 / 180 / 0 / 0 | 2.091 / 2.578 / 2.632 | 1.456 | 112.87 | 180 / 180 | 8 |
| scheduling-0-fifo | beta | 60 / 60 / 0 / 0 | 2.611 / 2.620 / 2.623 | 1.697 | 34.96 | 60 / 60 | 8 |
| scheduling-1-baseline | beta | 60 / 60 / 0 / 0 | 0.957 / 0.968 / 0.971 | 0.186 | 288.12 | 60 / 60 | 8 |
| scheduling-1-fair | alpha | 180 / 180 / 0 / 0 | 2.295 / 2.685 / 2.731 | 1.547 | 104.27 | 180 / 180 | 8 |
| scheduling-1-fair | beta | 60 / 60 / 0 / 0 | 1.230 / 1.445 / 1.466 | 0.579 | 96.31 | 60 / 60 | 8 |
| scheduling-1-fifo | alpha | 180 / 180 / 0 / 0 | 1.949 / 2.458 / 2.513 | 1.490 | 110.55 | 180 / 180 | 8 |
| scheduling-1-fifo | beta | 60 / 60 / 0 / 0 | 2.481 / 2.486 / 2.488 | 1.722 | 34.50 | 60 / 60 | 8 |
| scheduling-2-baseline | beta | 60 / 60 / 0 / 0 | 0.914 / 0.924 / 0.926 | 0.161 | 334.69 | 60 / 60 | 8 |
| scheduling-2-fair | alpha | 180 / 180 / 0 / 0 | 2.201 / 2.732 / 2.851 | 1.718 | 92.93 | 180 / 180 | 8 |
| scheduling-2-fair | beta | 60 / 60 / 0 / 0 | 1.208 / 1.517 / 1.547 | 0.690 | 80.38 | 60 / 60 | 8 |
| scheduling-2-fifo | alpha | 180 / 180 / 0 / 0 | 2.024 / 2.511 / 2.568 | 1.493 | 110.13 | 180 / 180 | 8 |
| scheduling-2-fifo | beta | 60 / 60 / 0 / 0 | 2.521 / 2.528 / 2.531 | 1.714 | 34.64 | 60 / 60 | 8 |

## Median and range across trials

Each cell is median [minimum, maximum]. These are trial summaries, not confidence intervals.

| Arm | Tenant | p50 latency | p95 latency | p99 latency | Success/s |
|---|---|---|---|---|---|
| circuits False | alpha | 8.208 [8.015, 8.273] | 10.224 [9.855, 10.229] | 10.350 [9.997, 10.379] | 20.204 [20.056, 20.349] |
| circuits False | beta | 4.824 [4.753, 5.137] | 4.885 [4.842, 5.219] | 4.915 [4.848, 5.221] | 14.357 [13.639, 15.140] |
| circuits True | alpha | 9.891 [9.734, 9.893] | 11.760 [11.613, 11.806] | 11.903 [11.758, 11.964] | 17.150 [17.093, 17.171] |
| circuits True | beta | 1.144 [1.105, 1.157] | 1.148 [1.118, 1.166] | 1.150 [1.121, 1.171] | 171.528 [168.229, 177.763] |
| scheduling baseline | beta | 0.923 [0.914, 0.957] | 0.932 [0.924, 0.968] | 0.933 [0.926, 0.971] | 320.444 [288.118, 334.691] |
| scheduling fair | alpha | 2.201 [1.962, 2.295] | 2.685 [2.471, 2.732] | 2.731 [2.522, 2.851] | 104.272 [92.928, 108.934] |
| scheduling fair | beta | 1.208 [1.080, 1.230] | 1.445 [1.320, 1.517] | 1.466 [1.342, 1.547] | 96.312 [80.381, 99.744] |
| scheduling fifo | alpha | 2.024 [1.949, 2.091] | 2.511 [2.458, 2.578] | 2.568 [2.513, 2.632] | 110.553 [110.134, 112.872] |
| scheduling fifo | beta | 2.521 [2.481, 2.611] | 2.528 [2.486, 2.620] | 2.531 [2.488, 2.623] | 34.640 [34.502, 34.958] |

## Paired comparisons

- Scheduling trial 0: Beta p95 2.620 → 1.320s (49.6% lower).
- Scheduling trial 1: Beta p95 2.486 → 1.445s (41.9% lower).
- Scheduling trial 2: Beta p95 2.528 → 1.517s (40.0% lower).
- Paired Beta p95 reduction: median 41.9%, range 40.0–49.6%.
- Circuit trial 0: outage arrivals 222 → 10; healthy p95 4.885 → 1.166s; resume after recovery 0.159 → 1.670s.
  Enabled transitions: `{'circuit_opened': 1, 'circuit_probe_started': 3, 'circuit_reopened': 2, 'circuit_closed': 1}`. Cooldown and single-probe trace checks passed.
- Circuit trial 1: outage arrivals 212 → 12; healthy p95 5.219 → 1.148s; resume after recovery 0.202 → 1.655s.
  Enabled transitions: `{'circuit_opened': 1, 'circuit_probe_started': 3, 'circuit_reopened': 2, 'circuit_closed': 1}`. Cooldown and single-probe trace checks passed.
- Circuit trial 2: outage arrivals 236 → 12; healthy p95 4.842 → 1.118s; resume after recovery 0.256 → 1.710s.
  Enabled transitions: `{'circuit_opened': 1, 'circuit_probe_started': 3, 'circuit_reopened': 2, 'circuit_closed': 1}`. Cooldown and single-probe trace checks passed.
- Outage arrival reduction: median 94.9%, range 94.3–95.5%.

SIGKILL recovery: same delivery ID, generation 1 → 2, 1.972s restart-to-success; 0.031s expiry-to-reclaim. One receiver business effect.

Lost response: actual six-second post-commit response delay exceeded the five-second read timeout; timeout → retry → success, two verified arrivals and one inbox/business effect. Receiver deduplication protects local effects within retained identity scope; this is not universal exactly-once delivery.

Measured capacity 54.67/s; peak global backlog 30/30, peak workers 4/4; drain 0.019s. Admission counts: `{'202:accepted': 477, '503:global_backlog': 178}`.

| Stage | Offered/s | Accepted/s | Success/s | Responses |
|---|---|---|---|---|
| normal | 27.25 | 27.25 | 27.00 | {'202:accepted': 109} |
| overload | 109.25 | 64.75 | 58.25 | {'202:accepted': 259, '503:global_backlog': 178} |
| recovery | 27.25 | 27.25 | 33.75 | {'202:accepted': 109} |

## Evidence and limits

Each trial JSON contains configuration, durability settings, sample counts, queue observations and relevant timelines. The adjacent gzip CSV contains every cohort delivery, including its state and claim count; offer CSVs retain every scheduled offer and rejection. `host.json` records the source commit/dirty state and host/container resources. Scheduling JSON includes EXPLAIN (ANALYZE, BUFFERS).

Fair scheduling distributes new opportunities and cannot preempt active HTTP requests. Circuit state is local to one dispatcher; cooldown saves failed work but delays recovery detection. Receiver arrival logs are verified requests; outbound-call instrumentation is a sender observation, and a claim alone proves neither. Receiver business totals include the two healthy warmups in circuit trials.

The full suite separately exercises real PostgreSQL generation fencing, pre-send crash exhaustion, atomic admission races, replay, deadline behavior, non-destructive migration, and expired-but-running worker accounting. A dispatcher kill alone is not evidence of stale-result fencing.
