-- Once, as the sender owner, with the V3 API and all dispatchers stopped.
BEGIN;
SET LOCAL lock_timeout = '5s';
LOCK TABLE tenants, admission_guard, deliveries IN ACCESS EXCLUSIVE MODE;

ALTER TABLE tenants ADD COLUMN outstanding bigint NOT NULL DEFAULT 0 CHECK (outstanding >= 0);
ALTER TABLE admission_guard ADD COLUMN outstanding bigint NOT NULL DEFAULT 0 CHECK (outstanding >= 0);

UPDATE tenants t SET outstanding = d.n
FROM (
    SELECT tenant_id, count(*) AS n FROM deliveries
    WHERE state IN ('ready', 'leased') GROUP BY tenant_id
) d WHERE d.tenant_id = t.id;

UPDATE admission_guard SET outstanding = (SELECT coalesce(sum(outstanding), 0) FROM tenants)
WHERE singleton;

GRANT UPDATE (outstanding) ON tenants TO sender_runtime;
REVOKE UPDATE ON admission_guard FROM sender_runtime;
GRANT UPDATE (outstanding) ON admission_guard TO sender_runtime;

-- Verify against the source rows before committing, including idle tenants.
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT FROM admission_guard WHERE singleton AND outstanding = (
            SELECT count(*) FROM deliveries WHERE state IN ('ready', 'leased')
        )
    ) OR EXISTS (
        SELECT FROM tenants t LEFT JOIN deliveries d
          ON d.tenant_id = t.id AND d.state IN ('ready', 'leased')
        GROUP BY t.id HAVING t.outstanding <> count(d.id)
    ) THEN
        RAISE EXCEPTION 'V4 outstanding delivery verification failed';
    END IF;
END $$;
COMMIT;
