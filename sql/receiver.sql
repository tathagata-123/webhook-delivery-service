-- Separate receiver database. No sender tables or cross-database access.
CREATE TABLE inbox (
    endpoint_id uuid NOT NULL,
    delivery_id uuid NOT NULL,
    committed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (endpoint_id, delivery_id)
);
CREATE TABLE business (
    endpoint_id uuid PRIMARY KEY,
    effects bigint NOT NULL CHECK (effects >= 0)
);
-- Arrival evidence is independent of the business transaction (including rollbacks).
CREATE TABLE arrivals (
    endpoint_id uuid NOT NULL,
    delivery_id uuid NOT NULL,
    requests bigint NOT NULL DEFAULT 1 CHECK (requests > 0),
    first_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    last_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (endpoint_id, delivery_id)
);
-- Only the isolated lab and tests configure faults.
CREATE TABLE faults (
    endpoint_id uuid PRIMARY KEY,
    statuses integer[] NOT NULL DEFAULT '{}' CHECK (
        cardinality(statuses) <= 32 AND statuses <@ ARRAY[400,401,403,404,410,422,429,503]
    ),
    slow_headers double precision NOT NULL DEFAULT 0 CHECK (slow_headers BETWEEN 0 AND 30),
    commit_delay double precision NOT NULL DEFAULT 0 CHECK (commit_delay BETWEEN 0 AND 30),
    rollback_once boolean NOT NULL DEFAULT false,
    gate_once boolean NOT NULL DEFAULT false,
    gate_entered boolean NOT NULL DEFAULT false,
    released boolean NOT NULL DEFAULT false
);
