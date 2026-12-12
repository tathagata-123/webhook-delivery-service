"""Compact observations and summaries; nearest-rank percentiles, no plotting dependency."""
import csv
import gzip
import json
import math
import platform
import statistics
from collections import Counter
from datetime import datetime
from pathlib import Path


def seconds(value):
    return datetime.fromisoformat(str(value)).timestamp()


def percentile(values, p):
    return sorted(values)[max(0, math.ceil(len(values)*p)-1)] if values else None


def quantiles(values):
    return {label:percentile(values,p) for label,p in [('p50',.5),('p95',.95),('p99',.99)]}


def save_trial(lab, extra):
    rows=lab.conn.execute('''SELECT d.id,d.endpoint_id,t.name AS tenant,e.idempotency_key,
        e.accepted_at,d.state,d.claim_count,d.terminal_at,a.claimed_at AS first_claim
        FROM deliveries d JOIN events e ON e.id=d.event_id JOIN tenants t ON t.id=d.tenant_id
        LEFT JOIN attempts a ON a.delivery_id=d.id AND a.claim_number=1
        WHERE e.idempotency_key NOT LIKE 'warmup-%' ORDER BY e.accepted_at,d.id''').fetchall()
    arrivals={str(r['delivery_id']):r for r in lab.rc.execute('SELECT * FROM arrivals')}
    ids={str(r['id']) for r in rows}
    log=lab.events('dispatcher')
    calls=[r for r in log if r.get('event')=='outbound_call' and r['delivery_id'] in ids]
    results=[r for r in log if r.get('event')=='outbound_result' and r['delivery_id'] in ids]
    receiver_log=[r for r in lab.events('receiver') if str(r.get('delivery_id')) in ids]
    expected={(str(r['id']),n) for r in rows for n in range(1,r['claim_count']+1)}
    assert len(calls)==len(expected) and {(r['delivery_id'],r['claim_number']) for r in calls}==expected
    for attempt in lab.conn.execute('SELECT delivery_id,claim_number,finished_at FROM attempts'):
        assert attempt['finished_at'], 'Open attempt after drain'
        if str(attempt['delivery_id']) in ids:
            expected.remove((str(attempt['delivery_id']),attempt['claim_number']))
    assert not expected, 'Incomplete attempt history'
    assert sum(r['event']=='receiver_arrival' for r in receiver_log)==sum(
        arrivals.get(str(r['id']),{}).get('requests',0) for r in rows), 'Incomplete receiver instrumentation'
    owners={str(r['id']):r['tenant'] for r in rows}
    active=set()
    worker_peaks=Counter()
    for event in log:
        if event.get('event')=='dispatcher_ready':
            active.clear()  # A killed process no longer owns physical workers.
        identity=(event.get('delivery_id'),event.get('claim_number'))
        if identity[0] not in owners:
            continue
        if event['event']=='outbound_call':
            active.add(identity)
            for tenant,n in Counter(owners[delivery] for delivery,_ in active).items():
                worker_peaks[tenant]=max(worker_peaks[tenant],n)
        elif event['event']=='outbound_result':
            active.remove(identity)
    raw=[]
    for r in rows:
        raw.append({**r,'receiver_requests':arrivals.get(str(r['id']),{}).get('requests',0),
            'latency_s':(r['terminal_at']-r['accepted_at']).total_seconds() if r['state']=='succeeded' else None,
            'first_claim_s':(r['first_claim']-r['accepted_at']).total_seconds() if r['first_claim'] else None,
            'release_wait_s':seconds(r['first_claim'])-seconds(lab.release) if r['first_claim'] else None})
    tenants={}
    for tenant in sorted({r['tenant'] for r in raw}):
        cohort=[r for r in raw if r['tenant']==tenant]
        success=[r for r in cohort if r['state']=='succeeded']
        end=max([seconds(r['terminal_at']) for r in cohort if r['terminal_at']] or [seconds(lab.now())])
        duration=max(.000001,end-seconds(lab.release))
        tenant_ids={str(r['id']) for r in cohort}
        tenants[tenant]={'accepted_events':len({r['idempotency_key'] for r in cohort}),
            'deliveries':len(cohort),'succeeded':len(success),
            'dead':sum(r['state']=='dead' for r in cohort),
            'unresolved':sum(r['state'] in ('ready','leased') for r in cohort),
            'latency_s':quantiles([r['latency_s'] for r in success]),
            'first_claim_s':quantiles([r['first_claim_s'] for r in cohort if r['first_claim_s'] is not None]),
            'release_wait_s':quantiles([r['release_wait_s'] for r in cohort if r['release_wait_s'] is not None]),
            'throughput_s':len(success)/duration,'measurement_seconds':duration,
            'claims':sum(r['claim_count'] for r in cohort),'receiver_requests':sum(r['receiver_requests'] for r in cohort),
            'outbound_calls':sum(r['delivery_id'] in tenant_ids for r in calls),
            'peak_outbound_workers':worker_peaks[tenant],
            'claim_amplification':sum(r['claim_count'] for r in cohort)/len(cohort),
            'request_amplification':sum(r['receiver_requests'] for r in cohort)/len(cohort),
            'oldest_due_s':max([float(t['oldest']) for s in lab.samples for t in s['tenants'] if t['name']==tenant] or [0]),
            'peak_backlog':max([t['outstanding'] for s in lab.samples for t in s['tenants'] if t['name']==tenant] or [0])}
    peaks=[r['peak'] for r in log if r.get('event')=='futures']
    assert max(peaks or [0])<=int(lab.env['WORKERS'])
    assert all(t['unresolved']==0 and t['dead']==0 for t in tenants.values()), tenants
    # Every accepted logical destination must have exactly one inbox row after healthy drain.
    inbox={str(r['delivery_id']) for r in lab.rc.execute('SELECT delivery_id FROM inbox')}
    assert ids<=inbox
    total_inbox=lab.rc.execute('SELECT count(*) AS n FROM inbox').fetchone()['n']
    effects=lab.rc.execute('SELECT COALESCE(sum(effects),0) AS n FROM business').fetchone()['n']
    assert total_inbox==effects
    metadata={k:lab.env[k] for k in ('WORKERS','TENANT_CONCURRENCY','ENDPOINT_CONCURRENCY','GLOBAL_CAP',
        'DELIVERY_LIFETIME','MAX_CLAIMS','LEASE_SECONDS','RETRY_BASE','RETRY_CAP','POLL_INTERVAL','SCHEDULING_POLICY',
        'CIRCUIT_BREAKER_ENABLED','CIRCUIT_BREAKER_FAILURE_THRESHOLD','CIRCUIT_BREAKER_COOLDOWN_SECONDS')}
    shape, = lab.conn.execute('''SELECT DISTINCT octet_length(e.raw_payload) AS payload_bytes, count(*) AS fanout
        FROM events e JOIN deliveries d ON d.event_id=e.id GROUP BY e.id''').fetchall()
    metadata.update(seed=lab.seed,python=platform.python_version(),**shape,
        tenant_quotas=lab.conn.execute('SELECT name,token_rate,token_burst,backlog_cap,endpoint_cap FROM tenants ORDER BY name').fetchall(),
        postgres=lab.conn.execute('SELECT version() AS v').fetchone()['v'],
        durability={k:lab.conn.execute('SHOW '+k).fetchone()[k] for k in ('fsync','synchronous_commit','full_page_writes','data_checksums')})
    record={'name':lab.name,'mode':lab.args.mode,'release_at':lab.release,'config':metadata,'tenants':tenants,
        'peak_workers':max(peaks or [0]), 'peak_global_backlog':max([sum(t['outstanding'] for t in s['tenants']) for s in lab.samples] or [0]),
        'receiver_inbox_total':total_inbox,'receiver_effects_total':effects,
        'samples':lab.samples,**extra}
    if 'enabled' in extra or 'policy' in extra:
        record['pending_events'] = [r for r in log if r['event'] == 'futures' and r['delivery_id'] in ids]
    if 'enabled' in extra:
        transitions=[r for r in log if r.get('event','').startswith('circuit_')]
        record['transitions']=transitions
        record['transition_counts']=dict(Counter(r['event'] for r in transitions))
        unhealthy={str(r['id']) for r in raw if r['tenant']=='alpha'}
        start,end=seconds(extra['outage_at']),seconds(extra['recovered_at'])
        # The last release starts the cohort. The first was for warmup.
        trigger=next(r['triggered_at'] for r in reversed(log) if r['event']=='dispatcher_released')
        record['trigger_at']=trigger
        record['trigger_lag_s']=seconds(trigger)-start
        assert start<=seconds(trigger)<end, 'Dispatcher missed the outage'
        decisions=[r for r in receiver_log if r['event']=='receiver_arrival']
        record['receiver_decisions']=decisions
        for r in decisions:
            unavailable=r['delivery_id'] in unhealthy and start<=seconds(r['decided_at'])<end
            assert r['simulated_status']==(503 if unavailable else 204)
        record['outage_receiver_requests']=sum(r['simulated_status']==503 for r in decisions)
        record['failed_requests']=sum(r.get('status')==503 for r in results)
        assert record['failed_requests']==record['outage_receiver_requests']>0
        record['outbound_results']=dict(Counter(r['outcome'] for r in results))
        record['outage_claims']=sum(r.get('event')=='claim' and r.get('delivery_id') in unhealthy and
                                    start<=seconds(r['at'])<end for r in log)
        resumed=[seconds(r['at']) for r in results if r['delivery_id'] in unhealthy and r.get('status')==204 and seconds(r['at'])>=end]
        record['resume_after_recovery_s']=min(resumed)-end if resumed else None
        if extra['enabled']:
            assert all(record['transition_counts'].get(k,0)>0 for k in ('circuit_opened','circuit_probe_started','circuit_reopened','circuit_closed'))
            assert next(r for r in transitions if r['event']=='circuit_opened')['failure_count']==3
            for transition in transitions:
                if transition['new_state']=='OPEN':
                    at=seconds(transition['at'])
                    assert not any(r.get('event')=='claim' and r.get('delivery_id') in unhealthy and
                                   at<=seconds(r['at'])<at+1.99 for r in log), 'Claim during cooldown'
            for i,transition in enumerate(transitions):
                if transition['new_state']=='HALF_OPEN':
                    until=seconds(transitions[i+1]['at'])
                    # The probe's own claim precedes its HALF_OPEN transition.
                    assert not any(r.get('event')=='claim' and r.get('delivery_id') in unhealthy and
                        seconds(transition['at'])<seconds(r['at'])<until for r in log), 'Extra half-open claim'
    if 'offers' in record:
        offers=record.pop('offers')
        record['admission']=dict(Counter(str(r['status'])+':'+r['reason'] for r in offers))
        for r in offers:
            receipt=r.pop('receipt',None)
            r['accepted_deliveries']=len(receipt['deliveries']) if receipt else 0
            r['event_id']=receipt['event_id'] if receipt else None
        fields=sorted({k for r in offers for k in r})
        with gzip.open(lab.output/(lab.name+'-offers.csv.gz'),'wt') as stream:
            writer=csv.DictWriter(stream,fieldnames=fields)
            writer.writeheader()
            writer.writerows(offers)
        if 'stages' in record:
            record['stage_rates']={}
            for stage,rate,duration in record['stages']:
                obs=[r for r in offers if r['stage']==stage]
                begin=min(seconds(r['scheduled']) for r in obs)
                successes=sum(r['terminal_at'] is not None and r['state']=='succeeded' and
                              begin<=seconds(r['terminal_at'])<begin+duration for r in raw)
                record['stage_rates'][stage]={'target_offers_s':rate,'offers_s':len(obs)/duration,
                    'accepted_events_s':sum(r['status']==202 for r in obs)/duration,
                    'accepted_deliveries_s':sum(r['accepted_deliveries'] for r in obs)/duration,
                    'successful_deliveries_s':successes/duration,
                    'responses':dict(Counter(str(r['status'])+':'+r['reason'] for r in obs)),
                    'missed':sum(r['status']==0 for r in obs),'max_offer_lateness_s':max(r['offer_lateness_s'] for r in obs)}
    with gzip.open(lab.output/(lab.name+'.csv.gz'),'wt') as stream:
        writer=csv.DictWriter(stream,fieldnames=list(raw[0]) if raw else [])
        writer.writeheader()
        writer.writerows(raw)
    (lab.output/(lab.name+'.json')).write_text(json.dumps(record,default=str,indent=2)+'\n')
    print(json.dumps({'completed':lab.name,'tenants':tenants,'peak_workers':record['peak_workers']},default=str),flush=True)
    return record


def report(root):
    records=[json.loads(p.read_text()) for p in sorted(root.glob('*.json')) if p.name!='host.json']
    lines=['# Measured experiment results','',
        'Nearest-rank percentiles (`sorted[ceil(p*n)-1]`); seconds throughout. Success-only latency is event acceptance → durable success. '
        'First-claim wait starts at acceptance; release-wait starts at the common dispatcher release. '
        'Throughput is successes / (last cohort terminal time − release). Warmups are excluded. '
        'Dead and unresolved counts are always reported. Samples of due-queue age/backlog are observational; transaction tests prove hard limits.','',
        'Each trial records its seed in the configuration. Paired arms alternate order. '
        'Quick samples have weak p99 estimates; benchmark defaults collect 1,000 healthy completions per arm. '
        'These are local container measurements, not capacity guarantees.','',
        '| Trial | Tenant | Accepted / success / dead / unresolved | p50 / p95 / p99 latency | p95 release wait | Success/s | Claims / receiver requests | Peak workers |',
        '|---|---|---|---|---|---|---|---|']
    for r in records:
        for tenant,t in r['tenants'].items():
            fmt=lambda v: f'{v:.3f}' if v is not None else '—'
            lines.append(f"| {r['name']} | {tenant} | {t['deliveries']} / {t['succeeded']} / {t['dead']} / {t['unresolved']} | "+
                ' / '.join(fmt(t['latency_s'][p]) for p in ('p50','p95','p99'))+
                f" | {fmt(t['release_wait_s']['p95'])} | {t['throughput_s']:.2f} | {t['claims']} / {t['receiver_requests']} | {r['peak_workers']} |")
    lines+=['','## Median and range across trials','',
        'Each cell is median [minimum, maximum]. These are trial summaries, not confidence intervals.','',
        '| Arm | Tenant | p50 latency | p95 latency | p99 latency | Success/s |','|---|---|---|---|---|---|']
    groups={}
    for r in records:
        arm=('scheduling '+r['policy']) if 'policy' in r else ('circuits '+str(r['enabled'])) if 'enabled' in r else None
        if arm:
            for tenant,t in r['tenants'].items():
                groups.setdefault((arm,tenant),[]).append(t)
    for (arm,tenant),items in sorted(groups.items()):
        cells=[]
        for key in ('p50','p95','p99','throughput_s'):
            values=[t[key] if key=='throughput_s' else t['latency_s'][key] for t in items]
            cells.append(f'{statistics.median(values):.3f} [{min(values):.3f}, {max(values):.3f}]')
        lines.append(f'| {arm} | {tenant} | '+' | '.join(cells)+' |')
    lines+=['','## Paired comparisons','']
    improvements=[]
    for fifo in [r for r in records if r.get('policy')=='fifo']:
        fair=next(r for r in records if r.get('policy')=='fair' and r['trial']==fifo['trial'])
        a,b=fifo['tenants']['beta']['latency_s']['p95'],fair['tenants']['beta']['latency_s']['p95']
        improvements.append(100*(a-b)/a)
        lines.append(f"- Scheduling trial {fifo['trial']}: Beta p95 {a:.3f} → {b:.3f}s ({improvements[-1]:.1f}% lower).")
    if improvements:
        lines.append(f'- Paired Beta p95 reduction: median {statistics.median(improvements):.1f}%, range {min(improvements):.1f}–{max(improvements):.1f}%.')
    circuit_reductions=[]
    for off in [r for r in records if r.get('enabled') is False]:
        on=next(r for r in records if r.get('enabled') is True and r['trial']==off['trial'])
        a,b=off['outage_receiver_requests'],on['outage_receiver_requests']
        circuit_reductions.append(100*(a-b)/a)
        lines.append(f"- Circuit trial {off['trial']}: outage arrivals {a} → {b}; healthy p95 "
                     f"{off['tenants']['beta']['latency_s']['p95']:.3f} → {on['tenants']['beta']['latency_s']['p95']:.3f}s; "
                     f"resume after recovery {off['resume_after_recovery_s']:.3f} → {on['resume_after_recovery_s']:.3f}s.")
        lines.append(f"  Enabled transitions: `{on['transition_counts']}`. Cooldown and single-probe trace checks passed.")
    if circuit_reductions:
        lines.append(f'- Outage arrival reduction: median {statistics.median(circuit_reductions):.1f}%, range {min(circuit_reductions):.1f}–{max(circuit_reductions):.1f}%.')
    for r in records:
        if r['name']=='crash':
            lines+=['',f"SIGKILL recovery: same delivery ID, claim 1 → 2, {r['recovery_from_restart_s']:.3f}s restart-to-success; "
                       f"{r['recovery_after_expiry_s']:.3f}s expiry-to-reclaim. One receiver business effect."]
        if r['name']=='duplicate':
            lines+=['','Lost response: actual six-second post-commit response delay exceeded the five-second read timeout; '
                       'timeout → retry → success, two verified arrivals and one inbox/business effect. '
                       'Receiver deduplication protects local effects within retained identity scope; this is not universal exactly-once delivery.']
        if r['name']=='overload':
            lines+=['',f"Measured capacity {r['estimated_capacity_s']:.2f}/s; peak global backlog {r['peak_global_backlog']}/30, "
                       f"peak workers {r['peak_workers']}/4; drain {r['drain_seconds']:.3f}s"+
                       (' (includes dispatcher shutdown; upper bound)' if 'drain_started_at' not in r else '')+
                       f". Admission counts: `{r['admission']}`.",
                       '', '| Stage | Offered/s | Accepted/s | Success/s | Responses |','|---|---|---|---|---|']
            for stage,s in r['stage_rates'].items():
                lines.append(f"| {stage} | {s['offers_s']:.2f} | {s['accepted_events_s']:.2f} | {s['successful_deliveries_s']:.2f} | {s['responses']} |")
    lines+=['','## Evidence and limits','',
        'Each trial JSON contains configuration, durability settings, sample counts, queue observations and relevant timelines. '
        'The adjacent gzip CSV contains every cohort delivery, including its state and claim count; offer CSVs retain every scheduled offer and rejection. '
        '`host.json` records the source commit/dirty state and host/container resources.','',
        'Fair scheduling distributes new opportunities and cannot preempt active HTTP requests. Circuit state is local to one dispatcher; '
        'cooldown saves failed work but delays recovery detection. Receiver arrival logs are verified requests; outbound-call instrumentation is '
        'a sender observation, and a claim alone proves neither. Receiver business totals include the two healthy warmups in circuit trials.','',
        'The full suite separately exercises PostgreSQL lease and attempt checks, pre-send crash exhaustion, atomic admission races, '
        'terminal states, deadlines and expired-but-running worker accounting. '
        'A dispatcher kill alone is not evidence of stale-result fencing.']
    (root/'SUMMARY.md').write_text('\n'.join(lines)+'\n')


if __name__=='__main__':
    import sys
    report(Path(sys.argv[1]))
