import io
import json
import time
from concurrent.futures import ThreadPoolExecutor

from app.metrics import emit


def test_concurrent_metric_records_remain_complete_json(monkeypatch):
    class SlowStream(io.StringIO):
        def write(self, value):
            result = super().write(value)
            time.sleep(0.001)  # Expose print's separate record/newline writes.
            return result
    stream = SlowStream()
    monkeypatch.setattr('sys.stdout', stream)
    with ThreadPoolExecutor(max_workers=8) as executor:
        list(executor.map(lambda n: emit('observation', number=n), range(40)))
    records = [json.loads(line) for line in stream.getvalue().splitlines()]
    assert len(records) == 40
    assert {r['number'] for r in records} == set(range(40))
