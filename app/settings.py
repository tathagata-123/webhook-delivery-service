"""Trusted configuration; credentials identify tenants, never request fields."""
import json
import math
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
    global_cap: int = 2000
    max_payload: int = 65536
    concurrency: int = 16
    body_timeout: float = 5.0
    delivery_lifetime: int = 600
    workers: int = 8
    tenant_concurrency: int = 4
    endpoint_concurrency: int = 2
    lease_seconds: float = 30
    max_claims: int = 5
    retry_base: float = 1
    retry_cap: float = 60
    poll_interval: float = 0.1
    sweep_limit: int = 100
    scheduling_policy: str = 'fifo'
    replay_max_age: int = 604800
    circuit_breaker_enabled: bool = False
    circuit_breaker_failure_threshold: int = 5
    circuit_breaker_cooldown_seconds: float = 30

    def __post_init__(self):
        if type(self.circuit_breaker_enabled) is not bool:
            raise ValueError('circuit_breaker_enabled must be a Boolean')
        if (type(self.circuit_breaker_failure_threshold) is not int
                or not 1 <= self.circuit_breaker_failure_threshold <= 1000):
            raise ValueError('circuit_breaker_failure_threshold must be an integer in 1..1000')
        cooldown = self.circuit_breaker_cooldown_seconds
        if type(cooldown) not in (int, float) or not 0 < cooldown <= 3600 or not math.isfinite(cooldown):
            raise ValueError('circuit_breaker_cooldown_seconds outside (0,3600]')
        bounds = {'workers': 128, 'tenant_concurrency': 128, 'endpoint_concurrency': 128,
                  'max_claims': 100, 'sweep_limit': 1000, 'lease_seconds': 3600,
                  'poll_interval': 10, 'delivery_lifetime': 604800, 'replay_max_age': 604800,
                  'global_cap': 1000000, 'pool_size': 128, 'pool_timeout': 60,
                  'concurrency': 256, 'body_timeout': 60, 'max_payload': 65536,
                  'lock_timeout_ms': 60000, 'statement_timeout_ms': 60000}
        for name, maximum in bounds.items():
            value = getattr(self, name)
            if not math.isfinite(value) or not 0 < value <= maximum:
                raise ValueError(name + ' outside supported range')
        if not 0 <= self.retry_base <= self.retry_cap <= 3600:
            raise ValueError('Retry delays outside supported range')
        if self.scheduling_policy not in ('fifo', 'fair'):
            raise ValueError('SCHEDULING_POLICY must be fifo or fair')
        if len(self.tenants) > 128:
            raise ValueError('Provision at most 128 tenants')


def load_settings() -> Settings:
    config = json.loads(Path(os.environ['CONFIG_PATH']).read_text())
    if not 1 <= len(config['tenants']) <= 128 or len(config['bindings']) > 1024:
        raise ValueError('Provision 1..128 tenants and at most 1024 bindings')
    local = os.environ.get('LOCAL_DEMO') == '1'
    if config.get('local_demo') and not local:
        raise ValueError('Demo credentials require LOCAL_DEMO=1')
    tenant_ids = set()
    hashes = {config['operator_hash']}
    for tenant in config['tenants']:
        for name, default, minimum, maximum in (
                ('token_rate', 10, 0.001, 100000), ('token_burst', 20, 1, 100000),
                ('backlog_cap', 500, 1, 1000000), ('endpoint_cap', 8, 1, 8)):
            value = tenant.setdefault(name, default)
            if type(value) not in (int, float) or not math.isfinite(value) or not minimum <= value <= maximum:
                raise ValueError('Invalid tenant ' + name)
            if name.endswith('_cap') and type(value) is not int:
                raise ValueError('Caps must be integers')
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
    overrides = {}
    enabled = os.environ.get('CIRCUIT_BREAKER_ENABLED', 'false').strip().lower()
    if enabled not in ('true', 'false'):
        raise ValueError('CIRCUIT_BREAKER_ENABLED must be true or false')
    overrides['circuit_breaker_enabled'] = enabled == 'true'
    for name in ('workers', 'tenant_concurrency', 'endpoint_concurrency', 'global_cap',
                 'delivery_lifetime', 'max_claims', 'replay_max_age', 'sweep_limit',
                 'circuit_breaker_failure_threshold'):
        if name.upper() in os.environ:
            overrides[name] = int(os.environ[name.upper()])
    for name in ('lease_seconds', 'retry_base', 'retry_cap', 'poll_interval',
                 'circuit_breaker_cooldown_seconds'):
        if name.upper() in os.environ:
            overrides[name] = float(os.environ[name.upper()])
    return Settings(os.environ['DATABASE_URL'], tuple(config['tenants']), tuple(bindings),
                    config['operator_hash'], scheduling_policy=os.environ.get('SCHEDULING_POLICY', 'fifo'),
                    **overrides)
