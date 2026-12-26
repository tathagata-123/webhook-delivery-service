"""Generate private credentials for one fresh local Compose project."""
import hashlib
import json
import os
import secrets
from pathlib import Path
from uuid import NAMESPACE_URL, uuid5


def main():
    root = Path('.local')
    root.mkdir(mode=0o700, exist_ok=True)
    if any(root.iterdir()):
        raise SystemExit('Use a fresh directory. Existing .local files left unchanged.')

    def write(name, content):
        fd = os.open(root / name, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, 'w') as stream:
            stream.write(content)

    tokens = {name: secrets.token_hex(32) for name in ('alpha', 'beta')}
    tenants, signing = [], {}
    for name, token in tokens.items():
        tenant_id = str(uuid5(NAMESPACE_URL, 'webhook-local/' + name))
        signing[tenant_id] = secrets.token_hex(32)
        tenants.append({'id': tenant_id, 'name': name,
                        'credential_hash': hashlib.sha256(token.encode()).hexdigest(),
                        'token_burst': 20, 'token_rate': 10, 'backlog_cap': 500, 'endpoint_cap': 8})
    write('config.json', json.dumps({'local_demo': True, 'tenants': tenants}, indent=2) + '\n')
    write('tokens.json', json.dumps(tokens) + '\n')
    write('signing.json', json.dumps(signing) + '\n')
    runtime = {key: secrets.token_hex(32) for key in ('SENDER_RUNTIME_PASSWORD', 'RECEIVER_PASSWORD')}
    private = ('POSTGRES_PASSWORD', 'TEST_PASSWORD', 'TEST_SENDER_PASSWORD', 'TEST_RECEIVER_PASSWORD')
    passwords = {key: secrets.token_hex(32) for key in private}
    passwords.update(runtime)
    passwords['RECEIVER_TENANT_IDS'] = ','.join(signing)
    write('compose.env', ''.join(f'{key}={value}\n' for key, value in passwords.items()))
    print('Local fixture ready in .local/ (private, for local use only).')
    return runtime


if __name__ == '__main__':
    main()
