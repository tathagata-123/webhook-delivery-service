-- Apply once to a bootstrapped pre-subscription sender with services stopped.
-- Existing events, deliveries, attempts and endpoint bindings remain untouched.
BEGIN;
SELECT singleton FROM admission_guard FOR UPDATE;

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
INSERT INTO subscriptions (tenant_id, endpoint_id, event_type)
    SELECT tenant_id, id, '*' FROM endpoints;
CREATE TRIGGER immutable_subscriptions BEFORE UPDATE OR DELETE ON subscriptions
    FOR EACH ROW EXECUTE FUNCTION reject_immutable_change();
COMMIT;
