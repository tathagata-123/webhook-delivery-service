"""Bounded JSON events and a read-only database summary; no in-memory time series."""
import json
from datetime import datetime, timezone
from threading import Lock


_output_lock = Lock()


def emit(event, **fields):
    # print writes the record and newline separately. Receiver threads must not interleave them.
    with _output_lock:
        print(json.dumps({'at': datetime.now(timezone.utc).isoformat(), 'event': event,
                          **fields}, default=str), flush=True)


def summary(conn, settings):
    # Fixed state cardinality; IDs belong in traces, never aggregate dimensions.
    with conn.transaction():
        conn.execute('SET TRANSACTION READ ONLY')
        states = conn.execute('SELECT state, count(*) AS count FROM deliveries GROUP BY state ORDER BY state').fetchall()
        due = conn.execute('''
            SELECT EXTRACT(EPOCH FROM clock_timestamp() - min(available_at)) AS oldest_due_seconds
            FROM deliveries WHERE state = 'ready' AND available_at <= clock_timestamp()
              AND deadline > clock_timestamp() AND claim_count < %s
        ''', (settings.max_claims,)).fetchone()
        latency = conn.execute('''
            SELECT count(*) AS deliveries, avg(EXTRACT(EPOCH FROM a.claimed_at - e.accepted_at)) AS first_claim_seconds,
                   avg(EXTRACT(EPOCH FROM d.terminal_at - e.accepted_at)) AS completion_seconds
            FROM deliveries d JOIN events e ON e.id = d.event_id
            LEFT JOIN attempts a ON a.delivery_id = d.id AND a.claim_number = 1
        ''').fetchone()
    return {'states': states, **due, **latency}


def main():
    import psycopg
    from psycopg.rows import dict_row
    from app.settings import load_settings
    settings = load_settings()
    with psycopg.connect(settings.database_url, autocommit=True, row_factory=dict_row) as conn:
        print(json.dumps(summary(conn, settings), default=str))


if __name__ == '__main__':
    main()
