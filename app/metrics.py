"""Serialize short JSON events from concurrent workers."""
import json
from datetime import datetime, timezone
from threading import Lock


_output_lock = Lock()


def emit(event, **fields):
    # print writes the record and newline separately. Receiver threads must not interleave them.
    with _output_lock:
        print(json.dumps({'at': datetime.now(timezone.utc).isoformat(), 'event': event,
                          **fields}, default=str), flush=True)
