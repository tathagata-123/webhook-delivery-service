-- Run once against an empty database. Bootstrap refuses a populated database.
CREATE TABLE admission_guard (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton)
);
INSERT INTO admission_guard VALUES (true);

CREATE TABLE tenants (
    id uuid PRIMARY KEY,
    name text NOT NULL UNIQUE,
    token_balance numeric NOT NULL CHECK (token_balance >= 0),
    last_refill timestamptz NOT NULL,
    token_rate numeric NOT NULL CHECK (token_rate > 0),
    token_burst numeric NOT NULL CHECK (token_burst >= 1),
    backlog_cap integer NOT NULL CHECK (backlog_cap > 0),
    endpoint_cap integer NOT NULL DEFAULT 8 CHECK (endpoint_cap BETWEEN 1 AND 8),
    CHECK (token_balance <= token_burst)
);

CREATE TABLE endpoints (
    id uuid PRIMARY KEY,
    tenant_id uuid NOT NULL REFERENCES tenants(id),
    alias text NOT NULL CHECK (length(alias) BETWEEN 1 AND 64),
    receiver_url text NOT NULL,
    secret_ref text NOT NULL,
    registered_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (tenant_id, alias),
    UNIQUE (tenant_id, id)
);

CREATE TABLE subscriptions (
    tenant_id uuid NOT NULL,
    endpoint_id uuid NOT NULL,
    event_type text COLLATE "C" NOT NULL CHECK (
        event_type = '*' OR (length(event_type) BETWEEN 1 AND 64
                            AND event_type ~ '^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$')
    ),
    PRIMARY KEY (tenant_id, endpoint_id, event_type),
    FOREIGN KEY (tenant_id, endpoint_id) REFERENCES endpoints(tenant_id, id)
);

CREATE TABLE events (
    id uuid PRIMARY KEY,
    tenant_id uuid NOT NULL REFERENCES tenants(id),
    idempotency_key text NOT NULL CHECK (octet_length(idempotency_key) BETWEEN 1 AND 128),
    payload_hash bytea NOT NULL CHECK (octet_length(payload_hash) = 32),
    raw_payload bytea NOT NULL CHECK (octet_length(raw_payload) BETWEEN 2 AND 65536),
    accepted_at timestamptz NOT NULL,
    UNIQUE (tenant_id, idempotency_key),
    UNIQUE (tenant_id, id)
);

CREATE TABLE deliveries (
    id uuid PRIMARY KEY,
    tenant_id uuid NOT NULL REFERENCES tenants(id),
    event_id uuid NOT NULL,
    endpoint_id uuid NOT NULL,
    state text NOT NULL DEFAULT 'ready' CHECK (state IN ('ready', 'leased', 'succeeded', 'dead')),
    available_at timestamptz NOT NULL,
    created_at timestamptz NOT NULL,
    generation bigint NOT NULL DEFAULT 0 CHECK (generation >= 0),
    run integer NOT NULL DEFAULT 1 CHECK (run >= 1),
    claim_count integer NOT NULL DEFAULT 0 CHECK (claim_count >= 0 AND claim_count <= generation),
    deadline timestamptz NOT NULL,
    lease_until timestamptz,
    terminal_at timestamptz,
    last_outcome text CHECK (length(last_outcome) <= 256),
    last_status integer CHECK (last_status BETWEEN 100 AND 599),
    FOREIGN KEY (tenant_id, event_id) REFERENCES events(tenant_id, id),
    FOREIGN KEY (tenant_id, endpoint_id) REFERENCES endpoints(tenant_id, id),
    UNIQUE (event_id, endpoint_id),
    CHECK (deadline >= created_at),
    CHECK ((state = 'leased') = (lease_until IS NOT NULL)),
    CHECK ((state IN ('succeeded', 'dead')) = (terminal_at IS NOT NULL)),
    CHECK (state <> 'leased' OR (generation > 0 AND claim_count > 0))
);

CREATE TABLE attempts (
    delivery_id uuid NOT NULL REFERENCES deliveries(id),
    generation bigint NOT NULL CHECK (generation >= 1),
    run integer NOT NULL CHECK (run >= 1),
    claim_number integer NOT NULL CHECK (claim_number >= 1),
    claimed_at timestamptz NOT NULL,
    lease_until timestamptz NOT NULL,
    started_at timestamptz,
    finished_at timestamptz,
    status integer CHECK (status BETWEEN 100 AND 599),
    outcome text CHECK (length(outcome) <= 256),
    PRIMARY KEY (delivery_id, generation),
    UNIQUE (delivery_id, run, claim_number),
    CHECK (lease_until >= claimed_at),
    CHECK (started_at IS NULL OR started_at >= claimed_at),
    CHECK (finished_at IS NULL OR finished_at >= claimed_at)
);

CREATE TABLE replays (
    delivery_id uuid NOT NULL REFERENCES deliveries(id),
    from_run integer NOT NULL CHECK (from_run >= 1),
    to_run integer NOT NULL CHECK (to_run = from_run + 1),
    operator text NOT NULL CHECK (length(operator) BETWEEN 1 AND 128),
    reason text NOT NULL CHECK (length(reason) BETWEEN 1 AND 256),
    replayed_at timestamptz NOT NULL,
    PRIMARY KEY (delivery_id, from_run)
);

CREATE INDEX ready_global ON deliveries (available_at, id) WHERE state = 'ready';
CREATE INDEX ready_tenant ON deliveries (tenant_id, available_at, id) WHERE state = 'ready';
CREATE INDEX expired_leases ON deliveries (lease_until, id) WHERE state = 'leased';
CREATE INDEX ready_deadlines ON deliveries (deadline, id) WHERE state = 'ready';
CREATE INDEX outstanding_tenant ON deliveries (tenant_id) WHERE state IN ('ready', 'leased');
CREATE INDEX event_deliveries ON deliveries (tenant_id, event_id, endpoint_id);

-- An alias binding and an accepted event cannot change during this dataset's life.
CREATE FUNCTION reject_immutable_change() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'immutable row: %', TG_TABLE_NAME;
END;
$$;
CREATE TRIGGER immutable_endpoints BEFORE UPDATE OR DELETE ON endpoints
    FOR EACH ROW EXECUTE FUNCTION reject_immutable_change();
CREATE TRIGGER immutable_subscriptions BEFORE UPDATE OR DELETE ON subscriptions
    FOR EACH ROW EXECUTE FUNCTION reject_immutable_change();
CREATE TRIGGER immutable_events BEFORE UPDATE OR DELETE ON events
    FOR EACH ROW EXECUTE FUNCTION reject_immutable_change();
