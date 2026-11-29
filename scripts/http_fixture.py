"""Isolated local smoke fixture: verify a signature, optionally delay headers, return 204."""
import hashlib
import hmac
import json
import os
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path


def make_server(host, port, destinations, delay=0):
    # Values are (endpoint UUID string, secret bytes). No receipt store or deduplication.
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_GET(self):
            self.send_response(200 if self.path == '/healthz' else 404)
            self.send_header('Content-Length', '0')
            self.end_headers()

        def do_POST(self):
            self.connection.settimeout(5)
            try:
                length = int(self.headers.get('Content-Length', '-1'))
                if not 0 <= length <= 65536 or self.path not in destinations:
                    raise ValueError('Invalid request')
                raw = self.rfile.read(length)
                endpoint, secret = destinations[self.path]
                timestamp = self.headers['Webhook-Timestamp']
                delivery = self.headers['Webhook-Delivery-ID']
                prefix = f'v1.{timestamp}.{endpoint}.{delivery}.'.encode('ascii')
                expected = hmac.new(secret, prefix + raw, hashlib.sha256).hexdigest()
                valid = (len(raw) == length and self.headers['Webhook-Version'] == 'v1'
                         and self.headers['Webhook-Endpoint-ID'] == endpoint
                         and abs(time.time() - int(timestamp)) <= 60
                         and hmac.compare_digest(expected, self.headers.get('Webhook-Signature', '')))
            except (ValueError, TypeError, UnicodeError):
                valid = False
            if valid:
                time.sleep(delay)
            self.send_response(204 if valid else 401)
            self.send_header('Content-Length', '0')
            self.end_headers()
            print(json.dumps({'delivery_id': self.headers.get('Webhook-Delivery-ID'),
                              'signature_valid': valid, 'status': 204 if valid else 401}), flush=True)

    return ThreadingHTTPServer((host, port), Handler)


def main():
    if os.environ.get('LOCAL_DEMO') != '1':
        raise SystemExit('HTTP fixture requires LOCAL_DEMO=1')
    config = json.loads(Path(os.environ['CONFIG_PATH']).read_text())
    secrets = json.loads(Path('.local/secrets.json').read_text())
    from urllib.parse import urlsplit
    destinations = {urlsplit(b['url']).path: (b['id'], secrets[b['secret_ref']].encode('utf-8'))
                    for b in config['bindings']}
    # Delay makes the committed leased state observable in the scripted demonstration.
    with make_server('0.0.0.0', 9000, destinations, delay=0.3) as server:
        server.serve_forever()


if __name__ == '__main__':
    main()
