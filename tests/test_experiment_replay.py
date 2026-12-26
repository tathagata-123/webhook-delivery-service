"""A report requires its complete trial plan and independently derived metrics."""
import gzip
import json

import pytest

from experiments import report, run
from experiments.replay import trial_matrix


def test_source_fingerprint_without_git(tmp_path, monkeypatch):
    monkeypatch.setattr(run, 'ROOT', tmp_path)
    (tmp_path/'experiments').mkdir()
    for name in ('.dockerignore', 'Dockerfile', 'requirements.txt', 'pytest.ini',
                 'compose.yaml', 'experiments/compose.yaml'):
        (tmp_path/name).touch()
    script = tmp_path/'experiments/run.py'
    script.write_text('print(1)')
    before = run.source_identity()
    assert before['git_commit'] is None and before['dirty'] is None
    assert before == run.source_identity()
    script.write_text('print(2)')
    assert before['source_sha256'] != run.source_identity()['source_sha256']


def test_no_empty_or_partial_results(tmp_path):
    with pytest.raises(ValueError):
        report.report(tmp_path, 'benchmark')
    (tmp_path/'scheduling-0-fifo.raw.json.gz').touch()
    with pytest.raises(ValueError, match='scheduling-0-fair'):
        report.report(tmp_path, 'quick', experiment='scheduling')
    (tmp_path/'scheduling-0-fair.raw.json.gz').touch()
    with pytest.raises(ValueError, match='scheduling-1-fair'):
        report.report(tmp_path, 'quick', experiment='scheduling', trials=2)
    assert not (tmp_path/'SUMMARY.md').exists()


def test_empty_observations_cannot_support_a_saved_metric(tmp_path):
    for name, labels in trial_matrix(1)['scheduling'].items():
        with gzip.open(tmp_path/(name+'.raw.json.gz'), 'wt') as stream:
            json.dump(dict(name=name, mode='quick', seed=42, **labels, offers=[], deliveries=[]), stream)
        (tmp_path/(name+'.json')).write_text('{"throughput": 500}')
    (tmp_path/'scheduling.txt').write_text('==== 1 passed in 1s ====\n')
    with pytest.raises(ValueError, match='no offers'):
        report.report(tmp_path, 'quick', experiment='scheduling')


def test_single_trial_replays_the_requested_index(tmp_path, monkeypatch):
    monkeypatch.setenv('WEBHOOK_TRIAL_INDEX', '1')
    monkeypatch.setenv('WEBHOOK_SIDE', 'previous')
    # Isolate the reporter from the admission driver's database reconciliation.
    def derive(data, side):
        return dict(checks={'valid': side == 'previous'}, metrics={'rate': data['committed'] / data['elapsed']})

    monkeypatch.setattr(report, 'derive', derive)
    for name, labels in trial_matrix(3, 1)['admission'].items():
        with gzip.open(tmp_path/(name+'.raw.json.gz'), 'wt') as stream:
            json.dump(dict(name=name, mode='benchmark', seed=20261203, **labels, committed=3, elapsed=2), stream)
        (tmp_path/(name+'.json')).write_text('{"checks":{"valid":true},"metrics":{"rate":1.5}}')
    report.report(tmp_path, 'benchmark', experiment='admission', trials=3)
    assert json.loads((tmp_path/'evidence.json').read_text())['trials'] == 1

    def replay():
        report.report(tmp_path, 'benchmark', experiment='admission', index=1, side='previous', verify=True)

    replay()
    with pytest.raises(ValueError, match='admission-2-mixed'):
        report.report(tmp_path, 'benchmark', experiment='admission', side='previous', verify=True)
    path = tmp_path/'admission-1-probe.json'
    path.write_text('{"checks":{"valid":true},"metrics":{"rate":999}}')
    with pytest.raises(ValueError, match='Saved metrics disagree'):
        replay()
    assert json.loads(path.read_text())['metrics']['rate'] == 999


def test_replay_checks_host_plan_transcripts_aggregates_and_manifest(tmp_path):
    metadata = dict(options=dict(experiment='ingestion', mode='quick', trials=1), source_sha256='example')
    (tmp_path/'host.json').write_text(json.dumps(metadata))
    with pytest.raises(ValueError, match='test logs'):
        report.report(tmp_path)
    snapshot = '{"quota": 5}\n'
    (tmp_path/'ingestion.txt').write_text(snapshot + '=== 1 passed, 1 warning in 0.5s ===\n')
    (tmp_path/'ingestion.jsonl').write_text(snapshot)
    report.report(tmp_path)
    report.report(tmp_path, verify=True)
    (tmp_path/'pairs.json').write_text('{}')
    with pytest.raises(ValueError, match='pairs.json'):
        report.report(tmp_path, verify=True)
    report.report(tmp_path)
    (tmp_path/'raw.sha256').write_text('')
    with pytest.raises(ValueError, match='Raw files changed'):
        report.report(tmp_path, verify=True)
