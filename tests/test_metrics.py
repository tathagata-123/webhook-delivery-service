import io
import json
import time
from concurrent.futures import ThreadPoolExecutor

from app.metrics import emit, flush


def test_concurrent_metric_records_remain_complete_json(monkeypatch):
    class SlowStream(io.StringIO):
        def write(self, value):
            result = super().write(value)
            time.sleep(0.001)  # Expose print's separate record/newline writes.
            return result
    assert flush()
    stream = SlowStream()
    monkeypatch.setattr('sys.stdout', stream)
    with ThreadPoolExecutor(max_workers=8) as executor:
        list(executor.map(lambda n: emit('observation', number=n), range(40)))
    assert flush()
    records = [json.loads(line) for line in stream.getvalue().splitlines()]
    assert len(records) == 40
    assert {r['number'] for r in records} == set(range(40))


def test_slow_stdout_cannot_extend_a_duplicate_transaction(service, monkeypatch):
    from threading import Event
    from app import metrics
    from tests.helpers import accept, checked_backlog, send

    target = accept(service)
    assert flush()
    blocked, resume = Event(), Event()

    def slow_sink(line, flush):
        if json.loads(line)['event'] == 'duplicate_submission':
            blocked.set()
            resume.wait(4)

    monkeypatch.setattr(metrics, 'print', slow_sink, raising=False)
    try:
        duplicate = send(service)
        assert blocked.wait(1)
        assert duplicate.json()['deliveries'][0]['delivery_id'] == target
        assert send(service, key='other').status_code == 202
        assert checked_backlog(service.conn) == 2
        assert not flush(0.01)
    finally:
        resume.set()
        assert flush()


def test_failed_stdout_does_not_hide_receipt(service, monkeypatch):
    from app import metrics
    from tests.helpers import create, counts, send

    assert create(service).status_code == 201
    assert flush()
    written = []

    def broken_sink(line, flush):
        if json.loads(line)['event'] == 'acceptance':
            raise BrokenPipeError()
        written.append(json.loads(line))

    monkeypatch.setattr(metrics, 'print', broken_sink, raising=False)
    first = send(service)
    assert first.status_code == 202 and flush()
    assert send(service).json() == first.json() and flush()
    assert counts(service)['events'] == 1
    assert written[-1]['dropped_before'] == 1


def test_log_queue_overflow_reports_loss_and_recovers(monkeypatch):
    from threading import Event
    from app import metrics

    assert flush()
    blocked, release = Event(), Event()
    written = []

    def sink(line, flush):
        if not written:
            blocked.set()
            release.wait(3)
        written.append(json.loads(line))

    monkeypatch.setattr(metrics, 'print', sink, raising=False)
    with monkeypatch.context() as patch:
        patch.setattr(metrics._records, 'maxsize', 1)
        try:
            emit('slow')
            assert blocked.wait(1)
            emit('queued')
            emit('lost')
            assert not flush(0.01)
        finally:
            release.set()
    assert flush()
    emit('recovered')
    assert flush()
    assert [r['event'] for r in written] == ['slow', 'queued', 'recovered']
    assert written[-1]['dropped_before'] == 1
