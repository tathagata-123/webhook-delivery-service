"""Best-effort telemetry. Database commits must never depend on stdout."""
import atexit
import json
import time
from datetime import datetime, timezone
from queue import Full, Queue
from threading import Event, Lock, Thread


_records = Queue(maxsize=4096)
_lock = Lock()
_writer = None
_dropped = 0


def _write_records():
    global _dropped
    while True:
        record = _records.get()
        try:
            if isinstance(record, Event):
                record.set()
                continue
            print(json.dumps(record, default=str), flush=True)
        except Exception:
            # Restore any loss count carried by this failed record.
            with _lock:
                _dropped += 1 + record.get('dropped_before', 0)
        finally:
            _records.task_done()


def emit(event, **fields):
    global _writer, _dropped
    # Timestamp and enqueue in order. The writer never holds this lock during I/O.
    with _lock:
        if _writer is None:
            thread = Thread(target=_write_records, name='webhook-metrics', daemon=True)
            try:
                thread.start()
            except RuntimeError:
                _dropped += 1
                return
            _writer = thread
        record = {'at': datetime.now(timezone.utc).isoformat(), 'event': event,
                  'monotonic_s': time.monotonic(), **fields}
        if _dropped:
            record['dropped_before'] = _dropped
        try:
            _records.put_nowait(record)
        except Full:
            _dropped += 1
        else:
            _dropped = 0


def flush(timeout=1):
    """Bounded shutdown/test barrier. No request or transaction waits on it."""
    if _writer is None:
        return True
    done = Event()
    try:
        _records.put_nowait(done)
    except Full:
        return False
    return done.wait(timeout)


atexit.register(flush)
