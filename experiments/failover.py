"""A scripted restart, a waiting successor, and session loss with an HTTP call still alive."""
from collections import defaultdict
from statistics import median

from experiments.report import one_event, save_trial
from experiments.workload import burst


def run_case(lab):
    raw = lab.raw
    case = raw['failover_case']
    successor = raw['successor'] = 'replacement' if case == 'restart' else 'standby'
    endpoint = lab.create_endpoint()
    lab.create_endpoint('beta')
    lab.dispatch()
    leader = one_event(lab.events(), 'scheduler_promoted')
    if successor == 'standby':
        # The existing release file stays in place. A standby cannot reach dispatcher_ready yet.
        lab.start_dispatcher(successor)
        lab.until(lambda: any(r['event'] == 'scheduler_waiting' for r in lab.events(successor)), 15)

    def recovered():
        return lab.conn.execute('SELECT count(terminal_at) = 2 AS done FROM deliveries').fetchone()['done']

    lab.fault(endpoint, gate_once=True)
    try:
        burst(lab, 'alpha', 1)
        lab.await_committed_reply()
        raw['target_id'] = str(raw['before_kill']['id'])
        if case == 'session_loss':
            # Target only the recorded lock owner in this disposable sender database.
            raw['fault_at'] = lab.now()
            result = lab.conn.execute('''
                SELECT pg_terminate_backend(pid, 1000) AS terminated FROM pg_stat_activity a
                WHERE datname = current_database() AND pid = %s AND usename = 'sender_runtime'
                  AND application_name = 'webhook-dispatcher'
                  AND EXISTS (SELECT FROM pg_locks l WHERE l.pid = a.pid AND locktype = 'advisory' AND granted)
            ''', (leader['backend_pid'],)).fetchone()
            if not result or not result['terminated']:
                raise RuntimeError('Leader backend was not terminated')
            raw['terminated_pid'] = leader['backend_pid']
            burst(lab, 'beta', 1)
            # Keep the first response gated through the retry. The old read can time out.
            lab.until(recovered, 10, expected_exit=('dispatcher', 1))
        else:
            # The only slot is occupied, so Beta can queue before the same fault in both arms.
            burst(lab, 'beta', 1)
            raw['fault_at'] = lab.now()
            raw['exit_code'] = lab.stop('dispatcher', kill=True)
            raw['exited'] = lab.now()
    finally:
        raw['gate_release_requested'] = lab.now()
        lab.fault(endpoint, release=True)

    if case == 'session_loss':
        raw['exit_code'] = lab.processes['dispatcher'].wait(timeout=10)
        del lab.processes['dispatcher']
    else:
        if case == 'restart':
            lab.dispatch(name=successor)
        lab.until(recovered, 10)
    raw['successor_exit'] = lab.stop(successor)
    raw['stopped'] = lab.now()
    return save_trial(lab)


def summarize(trials, side):
    checks, samples = {}, defaultdict(list)
    for index, results in enumerate(trials):
        checks[f'trial_{index}_matched'] = results['restart']['inputs'] == results['sigkill']['inputs']
        for name, value in results['sigkill']['metrics'].items():
            if name.endswith('_s'):
                samples[f'sigkill_minus_restart_{name}'].append(value - results['restart']['metrics'][name])
        for case, result in results.items():
            for name, passed in result['checks'].items():
                checks[f'trial_{index}_{case}_{name}'] = passed
            for name, value in result['metrics'].items():
                samples[f'{case}_{name}'].append(value)
    metrics = {}
    for name, values in samples.items():
        metrics[name] = sum(values) if name == 'session_loss_overlap_observed_count' else median(values)
    evidence = dict(group='failover', side=side, trials=len(trials),
                    checks=checks, metrics=metrics)
    if not checks or not all(checks.values()):
        raise AssertionError('Incomplete or unmatched failover trials')
    return evidence
