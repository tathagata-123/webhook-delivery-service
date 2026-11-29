"""Read receiver evidence with the independent, SELECT-only observer credential."""
import argparse
import json
import os
from uuid import UUID

import psycopg
from psycopg.rows import dict_row


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--delivery', type=UUID)
    args = parser.parse_args()
    with psycopg.connect(os.environ['RECEIVER_READER_URL'], autocommit=True, row_factory=dict_row) as conn:
        with conn.transaction():
            conn.execute('SET TRANSACTION READ ONLY')
            if args.delivery:
                rows = conn.execute('''
                    SELECT a.*, i.committed_at FROM arrivals a LEFT JOIN inbox i USING (endpoint_id, delivery_id)
                    WHERE a.delivery_id = %s ORDER BY endpoint_id LIMIT 1024
                ''', (args.delivery,)).fetchall()
            else:
                rows = conn.execute('''
                    SELECT b.endpoint_id, b.effects,
                      (SELECT count(*) FROM inbox i WHERE i.endpoint_id = b.endpoint_id) AS inbox_keys,
                      (SELECT sum(requests) FROM arrivals a WHERE a.endpoint_id = b.endpoint_id) AS verified_arrivals
                    FROM business b ORDER BY endpoint_id LIMIT 1024
                ''').fetchall()
            gates = conn.execute('SELECT endpoint_id, gate_entered, released FROM faults ORDER BY endpoint_id LIMIT 1024').fetchall()
    print(json.dumps({'observations': rows, 'gates': gates}, default=str))


if __name__ == '__main__':
    main()
