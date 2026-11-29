"""Trusted configuration; credentials identify tenants, never request fields."""
import json
import os
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit
from uuid import UUID


@dataclass(frozen=True)
class Binding:
    tenant_id: UUID
    alias: str
    id: UUID
    url: str
    secret_ref: str


@dataclass(frozen=True)
class Settings:
    database_url: str
    tenants: tuple
    bindings: tuple[Binding, ...]
    operator_hash: str
    pool_size: int = 4
    pool_timeout: float = 0.5
    lock_timeout_ms: int = 500
    statement_timeout_ms: int = 3000
    global_cap: int = 1000
    max_payload: int = 65536
    concurrency: int = 16
    body_timeout: float = 5.0
    delivery_lifetime: int = 600
    workers: int = 4
    tenant_concurrency: int = 2
    endpoint_concurrency: int = 1
    lease_seconds: float = 30
    max_claims: int = 5
    retry_base: float = 1
    retry_cap: float = 60
    poll_interval: float = 0.1
    sweep_limit: int = 100

    def __post_init__(self):
        for name in ('workers', 'tenant_concurrency', 'endpoint_concurrency', 'max_claims',
                     'sweep_limit', 'lease_seconds', 'poll_interval', 'delivery_lifetime'):
            if getattr(self, name) <= 0:
                raise ValueError(name + ' must be positive')
        if self.retry_base < 0 or self.retry_cap < 0:
            raise ValueError('Retry delays must be nonnegative')


def load_settings() -> Settings:
    config = json.loads(Path(os.environ['CONFIG_PATH']).read_text())
    local = os.environ.get('LOCAL_DEMO') == '1'
    if config.get('local_demo') and not local:
        raise ValueError('Demo credentials require LOCAL_DEMO=1')
    tenant_ids = set()
    hashes = {config['operator_hash']}
    for tenant in config['tenants']:
        tenant_id = UUID(tenant['id'])
        if tenant_id in tenant_ids or tenant['credential_hash'] in hashes:
            raise ValueError('Tenant IDs and all credentials must be distinct')
        tenant_ids.add(tenant_id)
        hashes.add(tenant['credential_hash'])
    bindings = []
    aliases = set()
    endpoint_ids = set()
    for row in config['bindings']:
        binding = Binding(UUID(row['tenant_id']), row['alias'], UUID(row['id']),
                          row['url'], row['secret_ref'])
        url = urlsplit(binding.url)
        local_http = local and url.scheme == 'http' and url.hostname == 'receiver' and url.port == 9000
        if (url.scheme != 'https' and not local_http) or not url.hostname or url.username or url.password or url.fragment:
            raise ValueError('Bindings require HTTPS, except the explicit local receiver:9000')
        if binding.tenant_id not in tenant_ids or not binding.secret_ref or not 1 <= len(binding.alias) <= 64:
            raise ValueError('Invalid trusted binding')
        key = (binding.tenant_id, binding.alias)
        if key in aliases or binding.id in endpoint_ids:
            raise ValueError('Duplicate trusted binding')
        aliases.add(key)
        endpoint_ids.add(binding.id)
        bindings.append(binding)
    return Settings(os.environ['DATABASE_URL'], tuple(config['tenants']),
                    tuple(bindings), config['operator_hash'],
                    workers=int(os.environ.get('WORKERS', '4')),
                    tenant_concurrency=int(os.environ.get('TENANT_CONCURRENCY', '2')),
                    endpoint_concurrency=int(os.environ.get('ENDPOINT_CONCURRENCY', '1')))
