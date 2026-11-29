"""Generate reproducible, public-by-design LOCAL credentials into ignored files."""
import hashlib
import json
from pathlib import Path
from uuid import NAMESPACE_URL, uuid5


def fixed(label):
    return hashlib.sha256(('webhook-local-only-v1:' + label).encode()).hexdigest()


def write_private(path, content):
    if path.exists():
        if path.read_text() != content:
            raise SystemExit(f'Refusing to overwrite changed fixture: {path}')
        return
    # Exclusive creation with permissions applied before any credential is written.
    import os
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, 'w') as stream:
        stream.write(content)


def main():
    root = Path('.local')
    root.mkdir(mode=0o700, exist_ok=True)
    secrets = {'operator_token': fixed('operator'), 'database_password': fixed('database')}
    config = {'local_demo': True, 'tenants': [], 'bindings': [],
              'operator_hash': hashlib.sha256(secrets['operator_token'].encode()).hexdigest()}
    for name in ('alpha', 'beta'):
        tenant_id = str(uuid5(NAMESPACE_URL, 'webhook-local/' + name))
        token = fixed(name + '-tenant')
        secrets[name + '_token'] = token
        config['tenants'].append({'id': tenant_id, 'name': name,
                                  'credential_hash': hashlib.sha256(token.encode()).hexdigest(),
                                  'token_burst': 20, 'token_rate': 10, 'backlog_cap': 500, 'endpoint_cap': 8})
        for alias in ('primary', 'backup', 'audit'):
            ref = name + '_' + alias + '_signing'
            secrets[ref] = fixed(ref)
            config['bindings'].append({'tenant_id': tenant_id, 'alias': alias,
                                      'id': str(uuid5(NAMESPACE_URL, 'webhook-local/' + name + '/' + alias)),
                                      'url': f'http://receiver:9000/{name}/{alias}', 'secret_ref': ref})
    # Preserve provisioned Phase 1/2 quotas when repeating initialization.
    if (root / 'config.json').exists():
        previous = json.loads((root / 'config.json').read_text())
        by_id = {t['id']: t for t in previous['tenants']}
        for tenant in config['tenants']:
            for name in ('token_burst', 'token_rate', 'backlog_cap', 'endpoint_cap'):
                tenant[name] = by_id[tenant['id']][name]
    write_private(root / 'config.json', json.dumps(config, indent=2) + '\n')
    write_private(root / 'secrets.json', json.dumps(secrets, indent=2) + '\n')
    write_private(root / 'compose.env', 'POSTGRES_PASSWORD=' + secrets['database_password'] + '\n')
    print('Local fixture ready in .local/ (ignored; public demo material, never deploy).')


if __name__ == '__main__':
    main()
