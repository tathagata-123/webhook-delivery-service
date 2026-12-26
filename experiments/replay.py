"""Validate the entire requested trial matrix before aggregating any results."""
import argparse
from collections import defaultdict
import hashlib
import json
from pathlib import Path
import re


def trial_matrix(count, index=None):
    from experiments.borrowing import CASES, POLICIES

    groups = defaultdict(dict)
    groups['ingestion'] = {}
    groups['crash'] = {case: dict(trial=0) for case in ('crash', 'lost-reply', 'dead-with-effect')}
    groups['overload']['bucket'] = dict(trial=0)
    for t in range(count):
        for group, contrast in {
            'scheduling': ['fifo', 'fair'], 'tenant': ['free', 'capped'],
            'endpoint': ['free', 'capped'], 'circuits': ['off', 'on'], 'overload': ['free', 'bounded'],
        }.items():
            experiment = 'isolation' if group in ('tenant', 'endpoint') else group
            for arm in contrast:
                groups[experiment][f'{group}-{t}-{arm}'] = dict(trial=t, group=group, arm=arm, contrast=contrast)
        groups['overload'][f'capacity-{t}'] = dict(trial=t)
        for case in ('restart', 'sigkill', 'session_loss'):
            groups['failover'][f'failover-{t}-{case}'] = dict(trial=t, failover_case=case)
        for case in CASES:
            for arm in POLICIES:
                groups['borrowing'][f'borrowing-{case}-{t}-{arm}'] = dict(
                    trial=t, group='borrowing', case=case, arm=arm, contrast=list(POLICIES))
        if index is None or t == index:
            for case in ('sparse2', 'sparse16', 'sparse64', 'sparse', 'dense'):
                groups['active_tenants'][f'active-{t}-{case}'] = dict(trial=t, group='active_tenants', case=case)
            for case in ('probe', 'hot_serial', 'hot_concurrent', 'independent_serial', 'independent_concurrent', 'mixed'):
                groups['admission'][f'admission-{t}-{case}'] = dict(trial=t, group='admission', case=case)
    return groups


def plan(root, mode, experiment, trials, index, side):
    """Host metadata takes precedence. Older local runs can supply their plan explicitly."""
    if not __debug__:
        raise RuntimeError('Replay requires Python assertions. Disable optimization.')
    host = root / 'host.json'
    info = json.loads(host.read_text()) if host.exists() else {}
    args = info.get('options', {})
    for key, requested in (('experiment', experiment), ('mode', mode), ('trials', trials)):
        if requested is not None and key in args and args[key] != requested:
            raise ValueError(f'{key} disagrees with host.json')
    mode = args.get('mode', mode)
    experiment = args.get('experiment', experiment)
    minimum = {'quick': 1, 'benchmark': 3}.get(mode)
    count = args.get('trials', trials)
    count = minimum if count is None else count
    index = info.get('trial_index', index) if mode == 'benchmark' else None
    side = info.get('side', side or 'current')
    if (not minimum or not minimum <= count <= 10 or side not in ('current', 'previous')
            or index is not None and str(index) not in ('0', '1', '2')):
        raise ValueError('Invalid experiment mode, count, side or trial index')
    groups = trial_matrix(count, int(index) if index is not None else None)
    found = {p.name.removesuffix('.raw.json.gz') for p in root.glob('*.raw.json.gz')}
    tests = {p.stem for p in root.glob('*.txt')}
    if experiment is None:
        # Compatibility for report(root, mode) on a single unlabelled local run.
        experiment = next((g for g, files in groups.items() if found == files.keys()), None)
    if experiment != 'all' and experiment not in groups:
        raise ValueError('Missing or unknown experiment. Supply the complete run plan.')
    selected = set(groups) if experiment == 'all' else {experiment}
    expected = {name: trial for g in selected for name, trial in groups[g].items()}
    if found != expected.keys() or any(root.glob('*.failure.json')):
        raise ValueError(f'Incomplete or failed trial matrix. Unexpected or missing: {sorted(found ^ expected.keys())}')
    required_tests = selected - {'crash', 'admission', 'active_tenants', 'failover'}
    if tests != required_tests:
        raise ValueError(f'Unexpected or missing test logs: {sorted(tests ^ required_tests)}')
    for name in tests:
        lines = (root/(name+'.txt')).read_text().splitlines()
        if not lines or not re.fullmatch(r'=+ [1-9]\d* passed(?:, \d+ deselected)?(?:, \d+ warnings?)? in [^=]+ =+', lines[-1]):
            raise ValueError(f'No successful test result for {name}')
        if name in ('ingestion', 'overload'):
            snapshots = [line for line in lines if line.startswith('{') and '"quota":' in line]
            if not snapshots or snapshots != (root/(name+'.jsonl')).read_text().splitlines():
                raise ValueError(f'Missing or stale test snapshots for {name}')
    return mode, count, side, expected, args.get('seed'), index


def manifest(root):
    paths = [p for p in root.iterdir() if p.name.endswith(('.raw.json.gz', '.txt', '.jsonl')) or p.name == 'host.json']
    return ''.join(f'{hashlib.sha256(p.read_bytes()).hexdigest()}  {p.name}\n' for p in sorted(paths))


if __name__ == '__main__':
    from experiments.report import report

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('directory', type=Path)
    parser.add_argument('--mode', choices=('quick', 'benchmark'))
    parser.add_argument('--experiment')
    parser.add_argument('--trials', type=int)
    parser.add_argument('--trial-index', type=int)
    parser.add_argument('--side', default='current', choices=('current', 'previous'))
    args = parser.parse_args()
    report(args.directory, args.mode, experiment=args.experiment, trials=args.trials,
           index=args.trial_index, side=args.side, verify=True)
    print('Trial matrix, observations and saved results agree.')
