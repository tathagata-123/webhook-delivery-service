"""Add private runtime credentials without changing any existing Phase 1/2 fixture."""
import json
import secrets
from pathlib import Path
from urllib.parse import urlsplit

from scripts.local_fixture import write_private


def main():
    root = Path('.local')
    config = json.loads((root / 'config.json').read_text())
    existing = json.loads((root / 'secrets.json').read_text())
    env = root / 'phase3.env'
    if not env.exists():
        write_private(env, ''.join(name + '=' + secrets.token_hex(32) + '\n' for name in (
            'SENDER_RUNTIME_PASSWORD', 'RECEIVER_PASSWORD', 'RECEIVER_READER_PASSWORD', 'RECEIVER_CONTROL_TOKEN')))
    values = dict(line.split('=', 1) for line in env.read_text().splitlines())
    routes = {}
    signing = {}
    for binding in config['bindings']:
        path = urlsplit(binding['url']).path
        if path in routes:
            raise SystemExit('Receiver routes must be distinct across tenants')
        secret = existing[binding['secret_ref']]
        routes[path] = {'endpoint_id': binding['id'], 'secret': secret}
        signing[binding['secret_ref']] = secret
    write_private(root / 'receiver.json', json.dumps({'routes': routes,
                  'control_token': values['RECEIVER_CONTROL_TOKEN']}, indent=2) + '\n')
    write_private(root / 'signing.json', json.dumps(signing, indent=2) + '\n')
    print('Phase 3 runtime files ready; existing credentials and bindings unchanged.')


if __name__ == '__main__':
    main()
