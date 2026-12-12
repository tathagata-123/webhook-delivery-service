"""Persist observations first. Derive trial metrics and paired differences from those rows."""
import gzip
import json
import math
import platform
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
    slots = [r for r in raw['sender'] if r['event'] == 'futures']
    times = [r['monotonic_s'] for r in slots]
    for s in raw['samples']:
        i = bisect_right(times, s['at'])
        s['workers'] = slots[i-1]['outstanding'] if i else 0
    try:
        if not hasattr(lab, 'conn'):
            return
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
        metrics = measure(json.loads(encoded))
        (ROOT/(lab.name+'.json')).write_text(json.dumps(metrics, indent=2))
        print(lab.name, 'successes', metrics['success'], 'dead', metrics['dead'], flush=True)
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
    m.update(recovery_s=recovery, pre_peak=max(before, default=None), drain_s=max(0, end-last) if sent else None,
             peak_backlog=max(s['total'] for s in samples), lateness_p95=percentile([o['lateness_s'] for o in sent]))
    assert m['peak_backlog'] <= settings['global_cap']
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


def measure(d):
    trace = defaultdict(list)
    for r in d['sender'] + d['receiver']:
        trace[r['event']].append(r)
    settings = trace['dispatcher_ready'][0]['settings']
    attempts = {attempt(r): r for r in d['attempts']}
    reconcile(d, trace, attempts)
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
        if d.get('group') == 'endpoint':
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
    if d['name'] == 'bucket':
        m['refill_s'] = seconds(offers[-1]['last_refill'], offers[1]['last_refill'])
    if 'outage_end' in d:
        outage(d, trace, attempts, settings, m)
    return m


def inputs(d):
    plan = [(o['tenant'], o['key'], o['kind'], o['n'], o.get('due_s'), o.get('digest'), 'sent' in o) for o in d['offers']]
    settings = next(r['settings'] for r in d['sender'] if r['event'] == 'dispatcher_ready')
    setting = dict(scheduling='scheduling_policy', tenant='tenant_concurrency', endpoint='endpoint_concurrency',
                   overload='global_cap', circuits='circuit_breaker_enabled')[d['group']]
    settings.pop(setting)
    if d['group'] == 'overload':
        for q in d['quotas']:
            q.pop('backlog_cap')
    delays = sorted((d['endpoints'][r['endpoint_id']], r['slow_headers'], seconds(r['outage_end'], r['outage_start']))
                    for r in d['faults'])
    return dict(seed=d['seed'], offers=plan, settings=settings, quotas=d['quotas'], delays=delays, order=d['order'])


def report(root):
    lines = ['# Local evaluations', '', 'Seconds, deliveries/s and slot-seconds. Sampled backlog peaks are lower bounds.',
             'Circuit detection uses committed settlements with finished_at as a pre-commit proxy. A dash means unobserved.', '']
    for path in sorted(root.glob('*.txt')):
        lines.append(f'- {path.stem} checks — {path.read_text().splitlines()[-1].strip("= ")}')
    trials, differences, counts = [], defaultdict(list), Counter()
    pairs = defaultdict(dict)
    minimum = 3 if json.loads((root/'host.json').read_text())['options']['mode'] == 'benchmark' else 1
    for path in sorted(root.glob('*.raw.json.gz')):
        with gzip.open(path, 'rt') as stream:
            d = json.load(stream)
        m = json.loads((root/(d['name']+'.json')).read_text())
        if 'group' in d:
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
            show.update(('planned', 'sent', 'accepted', 'rejected_429', 'rejected_503', 'misses', 'other'))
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
    (root/'pairs.json').write_text(json.dumps(dict(trials=trials, differences=ranges), indent=2))
    (root/'SUMMARY.md').write_text('\n'.join(lines)+'\n')
    if any(n < minimum for n in counts.values()):
        raise ValueError('Insufficient complete matched pairs')
