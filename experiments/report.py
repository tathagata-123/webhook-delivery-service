"""Persist observations first. Derive trial metrics and paired differences from those rows."""
import gzip
import json
import math
import os
import platform
import signal
import statistics
from bisect import bisect_right
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path

ROOT = Path('/results')


def seconds(end, start):
    return (datetime.fromisoformat(end) - datetime.fromisoformat(start)).total_seconds()


def percentile(values, p=0.95):
    return sorted(values)[math.ceil(len(values)*p)-1] if values else None


def save_trial(lab, failure=None):
    path = ROOT/(lab.name+'.raw.json.gz')
    raw = lab.raw
    if failure:
        diagnostics = dict(error=failure, trial=lab.name, processes={k: p.poll() for k, p in lab.processes.items()})
        (ROOT/(lab.name+'.failure.json')).write_text(json.dumps(diagnostics))
        if path.exists():
            return
    raw.update(sender=lab.events(), receiver=lab.events('receiver'), api=lab.events('api'), python=platform.python_version())
    if 'successor' in raw:
        raw['successor_trace'] = lab.events(raw['successor'])
    slots = [r for r in raw['sender'] if r['event'] == 'futures']
    times = [r['monotonic_s'] for r in slots]
    for s in raw['samples']:
        i = bisect_right(times, s['at'])
        s['workers'] = slots[i-1]['outstanding'] if i else 0
    try:
        if not hasattr(lab, 'conn'):
            return
        if raw.get('group') == 'admission' and not failure:
            raw['final'] = lab.backlog()
        raw['database'] = lab.conn.execute("""SELECT version(), current_setting('fsync') AS fsync,
            current_setting('synchronous_commit') AS synchronous_commit, current_setting('full_page_writes') AS full_page_writes,
            current_setting('data_checksums') AS data_checksums""").fetchone()
        raw['quotas'] = lab.conn.execute('''SELECT name, token_rate, token_burst, backlog_cap, endpoint_cap
                                          FROM tenants ORDER BY name''').fetchall()
        raw['events'] = lab.conn.execute("""SELECT e.id, t.name AS tenant, idempotency_key AS key, accepted_at,
            octet_length(raw_payload) AS bytes, encode(sha256(raw_payload),'hex') AS digest FROM events e
            JOIN tenants t ON t.id=e.tenant_id ORDER BY accepted_at""").fetchall()
        for table in ('deliveries', 'attempts', 'faults', 'arrivals', 'inbox', 'business'):
            db = lab.conn if table in ('deliveries', 'attempts') else lab.rc
            raw[table] = db.execute('SELECT * FROM '+table+' ORDER BY 1,2').fetchall()
    finally:
        encoded = json.dumps(raw, default=str)
        with gzip.open(path, 'xt') as stream:
            stream.write(encoded)
    if not failure:
        metrics = derive(json.loads(encoded), os.getenv('WEBHOOK_SIDE', 'current'))
        if raw.get('group') == 'admission':
            print(lab.name, metrics['metrics'], flush=True)
        else:
            print(lab.name, 'successes', metrics['success'], 'dead', metrics['dead'], flush=True)
        (ROOT/(lab.name+'.json')).write_text(json.dumps(metrics, indent=2, allow_nan=False))
        return metrics


def derive(data, side):
    """Recording and offline replay use the same reconciliation and measurements."""
    if not data.get('offers') or not data.get('deliveries'):
        raise ValueError('Trial has no offers or deliveries')
    if data.get('group') == 'admission':
        from experiments.admission import measure_admission
        return measure_admission(data)
    metrics = measure(data)
    if data.get('group') == 'active_tenants':
        from experiments.active_tenants import observations
        metrics['active_tenants'] = observations(data, metrics, side)
    return metrics


def attempt(r):
    return r['delivery_id'], r['claim_number']


def destination(r):
    return r['endpoint_id'], r['delivery_id']


def reconcile(d, trace, attempts):
    offers = d['offers']
    accepted = {o['receipt']['event_id']: o for o in offers if o.get('status') == 202}
    assert set(accepted) == {e['id'] for e in d['events']}
    for e in d['events']:
        o = accepted[e['id']]
        assert all(e[k] == o[k] for k in ('tenant', 'key', 'digest')) and e['bytes'] == 256
    rows = d['deliveries']
    assert {(r['event_id'], r['endpoint_id'], r['id']) for r in rows} == {
        (key, r['endpoint_id'], r['delivery_id']) for key, o in accepted.items() for r in o['receipt']['deliveries']}
    assert len(rows) == len(accepted)
    if 'capacity' not in d and d['name'] != 'bucket':
        assert len(accepted) == len(offers)
    expected = {(r['id'], n) for r in rows for n in range(1, r['claim_count']+1)}
    assert set(attempts) == expected and all(a['finished_at'] for a in attempts.values())
    def ids(event):
        return Counter(map(attempt, trace[event]))
    submitted = Counter(attempt(r) for r in trace['futures'] if r['action'] == 'add')
    calls = ids('outbound_call')
    assert ids('claim') == Counter(expected)
    if d.get('failover_case') == 'session_loss':
        assert ids('result_discarded') == Counter({(d['target_id'], 1): 1})
        assert ids('settlement') + ids('stale_settlement') + ids('result_discarded') == ids('outbound_result')
    else:
        assert not ids('result_discarded')
        assert ids('settlement') + ids('stale_settlement') == ids('outbound_result')
    assert ids('outbound_result') <= calls <= submitted <= ids('claim')
    assert set(ids('settlement')) == {k for k, r in attempts.items() if r['outcome'] != 'lease_expired'}
    for r in trace['settlement']:
        assert r['outcome'] == attempts[attempt(r)]['outcome']
    verified = Counter(map(destination, trace['receiver_arrival']))
    assert verified == {destination(r): r['requests'] for r in d['arrivals']}
    assert Counter(map(destination, trace['receiver_commit'])) == Counter(
        destination(r) for r in trace['receiver_arrival'] if r['simulated_status'] == 204)
    inbox = set(map(destination, d['inbox']))
    assert Counter(inbox) == Counter(destination(r) for r in trace['receiver_commit'] if r['inserted'])
    assert Counter(e for e, _ in inbox) == {r['endpoint_id']: r['effects'] for r in d['business']}
    assert {(r['endpoint_id'], r['id']) for r in rows if r['state'] == 'succeeded'} <= inbox
    endpoints = {r['id']: r['endpoint_id'] for r in rows}
    assert verified <= Counter((endpoints[key], key) for key, _ in calls)


def occupancy(d, trace, settings, m):
    active, peak, used = {}, Counter(), Counter()
    for r in trace['futures']:
        key, at = attempt(r), r['monotonic_s']
        endpoint = d['endpoints'][r['endpoint_id']]
        if r['action'] == 'add':
            assert key not in active
            active[key] = at, endpoint
            counts = Counter(label for _, name in active.values() for label in (name, name.split('.')[0]))
            peak |= counts
        else:
            start, name = active.pop(key)
            assert name == endpoint and start <= at
            for label in (name, name.split('.')[0]):
                used[label] += at - start
        assert len(active) == r['outstanding'] <= settings['workers']
        if 'exit_mono' in d and at <= d['exit_mono']:  # The single killed worker has no remove event.
            assert len(active) == 1
            for label in (endpoint, endpoint.split('.')[0]):
                used[label] += d['exit_mono'] - at
            active.clear()
    assert not active and trace['dispatcher_done'][-1]['outstanding'] == 0
    for label, n in peak.items():
        assert n <= settings['endpoint_concurrency' if '.' in label else 'tenant_concurrency']
        m[label+'.peak'], m[label+'.slot_s'] = n, used[label]
    end = max((r['monotonic_s'] for r in trace['futures'] + trace['expiry']), default=d['start_mono'])
    m['peak_workers'] = max((r['outstanding'] for r in trace['futures']), default=0)
    m['slot_window_s'] = end - d['start_mono']
    m['idle_slot_s'] = settings['workers']*m['slot_window_s'] - sum(v for k, v in used.items() if '.' in k)
    return end


def live(d, m, end, settings):
    stage, samples = d['stage_s'], d['samples']
    sent = [o for o in d['offers'] if 'sent' in o]
    last = max((o['sent'] for o in sent), default=d['start_mono'])
    before = [s['total'] for s in samples if s['at'] < d['start_mono'] + stage]
    post = d['start_mono'] + 2*stage
    recovery = None
    for s in reversed(samples):
        if post <= s['at'] <= last:
            if not before or s['total'] > max(before):
                break
            recovery = s['at'] - post
    lateness = [o['lateness_s'] for o in sent]
    m.update(recovery_s=recovery, pre_peak=max(before, default=None), drain_s=max(0, end-last) if sent else None,
             peak_backlog=max(s['total'] for s in samples), lateness_p95=percentile(lateness),
             lateness_max=max(lateness, default=None))
    assert m['peak_backlog'] <= settings['global_cap']
    for sample in samples:
        assert len(sample['tenants']) == len(d['quotas'])
        for tenant in sample['tenants']:
            if tenant.get('tenant_count') is not None or tenant.get('global_count') is not None:
                assert tenant['tenant_count'] == tenant['outstanding']
                assert tenant['global_count'] == sample['total']
    for quota in d['quotas']:
        name = quota['name']
        peak = max(t['outstanding'] for s in samples for t in s['tenants'] if t['name'] == name)
        assert peak <= quota['backlog_cap']
        m[name+'.peak_backlog'] = peak
    assert all(o.get('reason') != 'tenant_rate' for o in sent)


def outage(d, trace, attempts, settings, m):
    start, cutoff = d['outage_start'], d['outage_end']
    alpha, = [key for key, name in d['endpoints'].items() if name == 'alpha.slow']
    ids = {r['id'] for r in d['deliveries'] if r['endpoint_id'] == alpha}
    trigger = trace['dispatcher_released'][0]['triggered_at']
    m['release_lag_s'] = seconds(trigger, start)
    assert 0 <= m['release_lag_s'] < seconds(cutoff, start)
    failed, restored = [], set()
    for r in trace['receiver_arrival']:
        alpha_request = r['endpoint_id'] == alpha
        unavailable = alpha_request and seconds(r['decided_at'], start) >= 0 > seconds(r['decided_at'], cutoff)
        assert r['simulated_status'] == (503 if unavailable else 204)
        if unavailable:
            failed.append(r['delivery_id'])
        elif alpha_request and seconds(r['decided_at'], cutoff) >= 0:
            restored.add(r['delivery_id'])
    healthy = {attempt(r): attempts[attempt(r)]['finished_at'] for r in trace['settlement']
               if r['delivery_id'] in restored and r['state'] == 'succeeded' and attempts[attempt(r)]['status'] == 204}
    m.update(outage_503=len(failed), distinct_hit=len(set(failed)), amplification=len(failed)/m['alpha.n'],
             detection_s=min((seconds(t, cutoff) for t in healthy.values()), default=None), probe_closure_s=None)
    if not settings['circuit_breaker_enabled']:
        assert not any(k.startswith('circuit_') for k in trace)
        return
    active, opened, probe = set(), None, None
    failures = 0
    for r in d['sender']:
        event, at = r['event'], r['monotonic_s']
        if event == 'settlement' and r['delivery_id'] in ids and opened is None and r['outcome'] == 'http_503':
            failures += 1
        if event == 'claim' and r['delivery_id'] in ids:
            assert probe is None
            if opened is not None:
                assert not active and at >= opened + settings['circuit_breaker_cooldown_seconds']
        if r.get('endpoint_id') != alpha:
            continue
        if event == 'futures':
            (active.add if r['action'] == 'add' else active.remove)(attempt(r))
        elif event == 'circuit_probe_started':
            probe, = active
            probe_start = at
            assert opened is not None
        elif event == 'circuit_closed':
            assert active == {probe} and probe in healthy
            m['probe_closure_s'] = at - probe_start
            opened = probe = None
        elif event in ('circuit_opened', 'circuit_reopened'):
            if event == 'circuit_opened':
                assert opened is None and failures == r['failure_count'] == settings['circuit_breaker_failure_threshold']
            else:
                assert active == {probe}
            opened, probe = at, None
    assert probe is None and bool(trace['circuit_opened']) == (failures >= settings['circuit_breaker_failure_threshold'])
    m['probes'] = len(trace['circuit_probe_started'])


def one_event(trace, event):
    records = [r for r in trace if r['event'] == event]
    if len(records) != 1:
        raise AssertionError(f'Expected one {event}, found {len(records)}')
    return records[0]


def measure_failover(d, attempts):
    """Run after the common offer, attempt, call and receiver reconciliation."""
    case, fault = d['failover_case'], d['fault_at']
    old, new = d['sender'], d['successor_trace']
    leader, promoted = one_event(old, 'scheduler_promoted'), one_event(new, 'scheduler_promoted')
    settings = one_event(old, 'dispatcher_ready')['settings']
    target = d['target_id']
    other, = [r for r in d['deliveries'] if r['id'] != target]
    delivery, = [r for r in d['deliveries'] if r['id'] == target]
    first, retry, beta = attempts[target, 1], attempts[target, 2], attempts[other['id'], 1]
    original_call = one_event(old, 'outbound_call')
    arrival, = [r for r in d['arrivals'] if r['delivery_id'] == target]
    inbox = [r for r in d['inbox'] if r['delivery_id'] == target]
    business, = [r for r in d['business'] if r['endpoint_id'] == delivery['endpoint_id']]
    success = sum(r['state'] == 'succeeded' for r in d['deliveries'])
    metrics = dict(
        fault_to_promotion_s=seconds(promoted['observed_at'], fault),
        fault_to_first_unrelated_claim_s=seconds(beta['claimed_at'], fault),
        expiry_to_reclaim_s=seconds(retry['claimed_at'], first['lease_until']),
        fault_to_recovery_s=seconds(delivery['terminal_at'], fault),
        target_attempts_count=delivery['claim_count'], target_arrivals_count=arrival['requests'],
        target_inbox_count=len(inbox), target_effects_count=business['effects'])
    checks = {
        'live_at_fault': first['lease_until'] == d['before_kill']['lease_until']
                         and seconds(first['lease_until'], fault) > 0
                         and seconds(fault, d['committed']['committed_at']) >= 0,
        'exclusive': leader['backend_pid'] != promoted['backend_pid']
                     and attempt(one_event(old, 'claim')) == attempt(original_call) == (target, 1)
                     and not any(r['event'] in ('settlement', 'stale_settlement', 'expiry') for r in old)
                     and attempt(one_event(new, 'expiry')) == (target, 1),
        'unrelated': other['tenant_id'] != delivery['tenant_id']
                     and 0 <= metrics['fault_to_promotion_s'] <= metrics['fault_to_first_unrelated_claim_s'],
        'same_settings': one_event(new, 'dispatcher_ready')['settings'] == settings,
        'successor_drained': d['successor_exit'] == 0 and one_event(new, 'dispatcher_done')['outstanding'] == 0,
        'recovered': success == 2 and len(attempts) == 3 and first['outcome'] == 'lease_expired'
                     and first['lease_until'] <= first['finished_at'] <= retry['claimed_at']
                     and retry['status'] == beta['status'] == 204,
        'duplicate_suppressed': arrival['requests'] == 2 and len(inbox) == business['effects'] == 1,
    }

    if case == 'restart':
        metrics.update(exit_to_restart_release_s=seconds(d['restart'], d['exited']),
                       restart_release_to_recovery_s=seconds(delivery['terminal_at'], d['restart']))
        checks['scripted_restart'] = seconds(promoted['observed_at'], d['exited']) >= 0
    else:
        waiting = one_event(new, 'scheduler_waiting')
        checks['waiting_before_fault'] = (new[:2] == [waiting, promoted] and
                                          waiting['backend_pid'] == promoted['backend_pid'] and
                                          seconds(fault, waiting['observed_at']) > 0 and
                                          seconds(first['lease_until'], promoted['observed_at']) > 0)

    if case == 'session_loss':
        result = one_event(old, 'outbound_result')
        checks['old_session_drained'] = (d['terminated_pid'] == leader['backend_pid'] and d['exit_code'] == 1 and
                                         one_event(old, 'dispatcher_session_error')['outstanding'] == 0 and
                                         attempt(one_event(old, 'result_discarded')) == (target, 1) and
                                         [r['action'] for r in old if r['event'] == 'futures'] == ['add', 'remove'])
        checks['spare_slot'] = settings['workers'] == 2 and beta['claimed_at'] < first['lease_until']
        checks['retry_before_release'] = retry['finished_at'] <= d['gate_release_requested']
        # All children run on one Linux monotonic clock. The receiver has no claim-number header.
        _, duplicate = [r for r in d['receiver'] if r['event'] == 'receiver_arrival' and r['delivery_id'] == target]
        metrics['overlap_observed_count'] = int(original_call['monotonic_s']
                                                < duplicate['monotonic_s'] < result['monotonic_s'])
    else:
        checks['killed_in_flight'] = (d['exit_code'] == -signal.SIGKILL and
                                      not any(r['event'] == 'outbound_result' for r in old))
        checks['full_until_expiry'] = settings['workers'] == 1 and beta['claimed_at'] >= first['lease_until']

    failed = [key for key, passed in checks.items() if not passed]
    if failed:
        raise AssertionError(f"{d['name']} failed {failed}")
    inputs = dict(settings=settings, seed=d['seed'], quotas=d['quotas'],
                  header_delays=[r['slow_headers'] for r in d['faults']],
                  offers=[(o['tenant'], o['key'], o['digest']) for o in d['offers']])
    return dict(success=success, dead=len(d['deliveries']) - success, inputs=inputs, checks=checks, metrics=metrics)


def measure(d):
    trace = defaultdict(list)
    for r in d['sender'] + d.get('successor_trace', []) + d['receiver']:
        trace[r['event']].append(r)
    attempts = {attempt(r): r for r in d['attempts']}
    reconcile(d, trace, attempts)
    if 'failover_case' in d:
        # Futures in two processes have independent lifetimes and outstanding counts.
        return measure_failover(d, attempts)
    settings = trace['dispatcher_ready'][0]['settings']
    rows, offers = d['deliveries'], d['offers']
    responses = Counter(o['status'] for o in offers if 'sent' in o)
    m = dict(planned=len(offers), sent=responses.total(), accepted=responses[202], misses=sum('missed_at' in o for o in offers),
             rejected_429=responses[429], rejected_503=responses[503],
             other=sum(v for k, v in responses.items() if k not in (202, 429, 503)),
             claims=len(attempts), starts=len(trace['outbound_call']), ends=len(trace['outbound_result']),
             verified=len(trace['receiver_arrival']), inbox=len(d['inbox']), effects=sum(r['effects'] for r in d['business']))
    reasons = Counter(o['reason'] for o in offers if o.get('status') in (429, 503))
    assert None not in reasons and m['planned'] == m['sent'] + m['misses']
    m.update(reasons)
    assert m['sent'] == m['accepted'] + m['rejected_429'] + m['rejected_503'] + m['other']
    events = {e['id']: e for e in d['events']}
    states = Counter(r['state'] for r in rows)
    m.update(n=len(rows), success=states['succeeded'], dead=states['dead'], censored=states['ready']+states['leased'],
             unclaimed=sum(not r['claim_count'] for r in rows))
    cohorts = defaultdict(list)
    for r in rows:
        e = events[r['event_id']]
        first = attempts.get((r['id'], 1))
        item = (r, e['accepted_at'], first['claimed_at'] if first else None)
        cohorts[e['tenant']+'.'].append(item)
        if d.get('group') in ('endpoint', 'borrowing'):
            cohorts[d['endpoints'][r['endpoint_id']]+'.'].append(item)
    for group, items in cohorts.items():
        success = [(r['terminal_at'], accepted) for r, accepted, _ in items if r['state'] == 'succeeded']
        values = dict(n=len(items), success=len(success), dead=sum(r['state'] == 'dead' for r, _, _ in items),
                      censored=sum(not r['terminal_at'] for r, _, _ in items), unclaimed=sum(not t for _, _, t in items),
                      latency_p95=percentile([seconds(end, a) for end, a in success]),
                      wait_p95=percentile([seconds(t, a) for _, a, t in items if t]))
        if 'capacity' not in d:
            values.update(release_wait_p95=percentile([seconds(t, d['release']) for _, _, t in items if t]),
                          completion_p95=percentile([seconds(end, d['release']) for end, _ in success]))
        m.update({group+k: v for k, v in values.items()})
    duration = max((seconds(r['terminal_at'], d['release']) for r in rows if r['terminal_at']), default=0)
    m['measurement_s'] = duration if duration > 0 and not m['censored'] else None
    m['throughput'] = m['success']/duration if m['measurement_s'] else None
    end = occupancy(d, trace, settings, m)
    if 'capacity' in d:
        live(d, m, end, settings)
    if d['name'] == 'crash':
        m['reclaim_after_expiry_s'] = seconds(d['attempts'][1]['claimed_at'], d['attempts'][0]['lease_until'])
        m['exit_to_restart_release_s'] = seconds(d['restart'], d['exited'])
        m['restart_release_to_recovery_s'] = seconds(d['deliveries'][0]['terminal_at'], d['restart'])
    if d['name'] == 'bucket':
        m['refill_s'] = seconds(offers[-1]['last_refill'], offers[1]['last_refill'])
    if 'outage_end' in d:
        outage(d, trace, attempts, settings, m)
    return m


def inputs(d):
    plan = [(o['tenant'], o['key'], o['kind'], o['n'], o.get('due_s'), o.get('digest'), 'sent' in o) for o in d['offers']]
    settings = next(r['settings'] for r in d['sender'] if r['event'] == 'dispatcher_ready').copy()
    if d['group'] == 'borrowing':
        for name in ('tenant_concurrency', 'endpoint_concurrency', 'tenant_soft_concurrency', 'endpoint_soft_concurrency'):
            settings.pop(name)
    else:
        setting = dict(scheduling='scheduling_policy', tenant='tenant_concurrency', endpoint='endpoint_concurrency',
                       overload='global_cap', circuits='circuit_breaker_enabled')[d['group']]
        settings.pop(setting)
    if d['group'] == 'overload':
        for q in d['quotas']:
            q.pop('backlog_cap')
    delays = sorted((d['endpoints'][r['endpoint_id']], r['slow_headers'], seconds(r['outage_end'], r['outage_start']))
                    for r in d['faults'])
    return dict(seed=d['seed'], offers=plan, settings=settings, quotas=d['quotas'], delays=delays, order=d['order'])


def summarize_cases(group, cases, side):
    checks, samples = {}, defaultdict(list)
    for (trial, case), result in cases.items():
        for name, value in result['checks'].items():
            checks[f'trial_{trial}_{case}_{name}'] = value
        for name, value in result['metrics'].items():
            samples[f'{case}_{name}'].append(value)
    if not checks or not all(checks.values()):
        raise ValueError(f"{group} checks failed: {[k for k in checks if not checks[k]]}")
    return dict(group=group, side=side, trials=len({t for t, _ in cases}), checks=checks,
                metrics={key: statistics.median(values) for key, values in samples.items()})


def compare_json(path, computed):
    # Serializing converts tuple pairs to the arrays that were saved on disk.
    actual = json.loads(path.read_text())
    if actual != json.loads(json.dumps(computed, allow_nan=False)):
        raise ValueError(f'Saved metrics disagree with raw observations in {path.name}')
    return actual


def report(root, mode=None, *, experiment=None, trials=None, index=None, side=None, verify=False):
    from experiments.replay import manifest, plan

    if not verify:
        if index is None:
            index = os.getenv('WEBHOOK_TRIAL_INDEX')
        if side is None:
            side = os.getenv('WEBHOOK_SIDE')
    mode, minimum, side, expected, seed, index = plan(root, mode, experiment, trials, index, side)
    evidence = defaultdict(dict)
    failover = defaultdict(dict)
    lines = ['# Local evaluations', '', 'Seconds, deliveries/s and slot-seconds. Sampled backlog peaks are lower bounds.',
             'Circuit detection uses committed settlements with finished_at as a pre-commit proxy. A dash means unobserved.', '']
    for path in sorted(root.glob('*.txt')):
        lines.append(f'- {path.stem} checks — {path.read_text().splitlines()[-1].strip("= ")}')
    trials, differences, counts = [], defaultdict(list), Counter()
    pairs = defaultdict(dict)
    borrowing = defaultdict(dict)
    for name, labels in sorted(expected.items()):
        with gzip.open(root/(name+'.raw.json.gz'), 'rt') as stream:
            d = json.load(stream)
        trial = labels['trial']
        single = index is not None and labels.get('group') in ('active_tenants', 'admission')
        if seed is None and not single:
            seed = d['seed'] - trial
        actual = {key: d[key] for key in ('trial', 'group', 'case', 'arm', 'contrast', 'failover_case') if key in d}
        if (d.get('name') != name or actual != labels or d.get('mode') != mode
                or d.get('seed') != (20261202 if single else seed) + trial):
            raise ValueError(f'Inconsistent trial metadata for {name}')
        m = derive(d, side)
        saved = compare_json(root/(name+'.json'), m)
        if 'failover_case' in d:
            failover[trial][d['failover_case']] = m
            values = m['metrics']
            line = (f"- {d['name']} — from fault to promotion {values['fault_to_promotion_s']} s, "
                    f"Beta claim {values['fault_to_first_unrelated_claim_s']} s, "
                    f"Alpha success {values['fault_to_recovery_s']} s. "
                    f"Expiry to reclaim {values['expiry_to_reclaim_s']} s. "
                    f"Alpha had {values['target_attempts_count']} attempts, {values['target_arrivals_count']} arrivals, "
                    f"{values['target_inbox_count']} inbox key and {values['target_effects_count']} effect.")
            if 'overlap_observed_count' in values:
                line += ' HTTP overlap observed.' if values['overlap_observed_count'] else ' HTTP overlap unobserved.'
            lines.append(line)
        elif d.get('group') == 'admission':
            evidence['admission'][trial, d['case']] = m
            # Historical traces printed rejection counters in Python set order.
            values = m['metrics']
            lines.append(f"- {d['name']} — " + ', '.join(f'{k} {values[k]:.5g}' for k in saved['metrics']))
        elif d.get('group') == 'active_tenants':
            evidence['active_tenants'][trial, d['case']] = m['active_tenants']
            values = m['active_tenants']['metrics']
            lines.append(f"- {d['name']} — " + ', '.join(f'{k} {v:.5g}' for k, v in values.items()))
        elif d.get('group') == 'borrowing':
            from experiments.borrowing import observations
            borrowing[d['case'], d['trial']][d['arm']] = observations(d, m)
        elif 'group' in d:
            pairs[(d['group'], d['trial'], *d['contrast'])][d['arm']] = inputs(d), m
        else:
            lines.append(f"- {d['name']} — {m['success']} succeeded, {m['dead']} dead, "
                         f"verified arrivals {m['verified']}, effects {m['effects']}")

    for (group, trial, a, b), arms in pairs.items():
        x, left = arms[a]
        y, right = arms[b]
        mismatch = [k for k in x if x[k] != y[k]]
        complete = not mismatch and left['throughput'] is not None and right['throughput'] is not None
        counts[group] += int(complete)
        delta = {k: right[k]-v for k, v in left.items() if v is not None and right.get(k) is not None}
        trials.append(dict(group=group, trial=trial, order=x['order'], contrast=[a,b], matched=not mismatch, mismatch=mismatch,
                           included=complete, baseline=left, comparison=right, difference=delta))
        lines.extend(['', f'## {group} {trial} ({" then ".join(x["order"])})', ''])
        if not complete:
            lines.append(f'Excluded — {mismatch or "incomplete window"}. See the raw schedules.\n')
        lines.extend([f'| Metric | {a} | {b} | {b} − {a} |', '|---|---:|---:|---:|'])
        show = {'success', 'dead', 'censored', 'throughput', 'idle_slot_s', 'recovery_s', 'drain_s',
                'amplification', 'detection_s', 'outage_503', 'distinct_hit', 'probe_closure_s'}
        if group == 'overload':
            show.update(('planned', 'sent', 'accepted', 'rejected_429', 'rejected_503', 'misses', 'other',
                         'lateness_p95', 'lateness_max'))
        for k in sorted(left.keys() | right.keys()):
            if complete and k in delta:
                differences[group, k].append(delta[k])
            if k in show or k.endswith(('latency_p95', 'release_wait_p95', 'peak_backlog')):
                cells = ['—' if v is None else f'{v:.5g}' for v in (left.get(k), right.get(k), delta.get(k))]
                lines.append(f'| {k} | ' + ' | '.join(cells) + ' |')
    ranges = {f'{g}.{k}': dict(n=len(v), median=statistics.median(v), low=min(v), high=max(v))
              for (g, k), v in differences.items()}
    if trials:
        lines.extend(['', '## Paired differences', '', 'Median [minimum, maximum] across included pairs.', ''])
        for k, r in ranges.items():
            if k.endswith(('.throughput', '.latency_p95', '.amplification', '.detection_s', '.idle_slot_s', '.recovery_s')):
                lines.append(f"- {k} ({r['n']}) {r['median']:+.5g} [{r['low']:+.5g}, {r['high']:+.5g}]")
    if any(n < minimum for n in counts.values()):
        raise ValueError('Insufficient complete matched pairs')
    results = {'pairs.json': dict(trials=trials, differences=ranges)}
    if failover:
        from experiments.failover import summarize
        results['evidence.json'] = summarize([failover[t] for t in range(minimum)], side)
    for group, cases in evidence.items():
        filename = group+'.evidence.json' if failover else 'evidence.json'
        results[filename] = summarize_cases(group, cases, side)
    if borrowing:
        from experiments.borrowing import summarize
        extra, values = summarize(borrowing, minimum, side)
        lines.extend(extra)
        results['borrowing.evidence.json' if failover else 'evidence.json'] = values

    summary = '\n'.join(lines)+'\n'
    hashes = manifest(root)
    if verify:
        for filename, result in results.items():
            compare_json(root/filename, result)
        if (root/'SUMMARY.md').read_text() != summary:
            raise ValueError('SUMMARY.md does not match the replay')
        # Pre-fix runs may have no manifest. New host metadata always requires one.
        if (root/'raw.sha256').exists() or ((root/'host.json').exists() and
                                           'source_sha256' in json.loads((root/'host.json').read_text())):
            if (root/'raw.sha256').read_text() != hashes:
                raise ValueError('Raw files changed since the run')
        return
    for filename, result in results.items():
        (root/filename).write_text(json.dumps(result, allow_nan=False, indent=2)+'\n')
    (root/'SUMMARY.md').write_text(summary)
    (root/'raw.sha256').write_text(hashes)
