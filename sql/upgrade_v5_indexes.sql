-- Optional for existing V4/V5 sender databases. Run offline as the sender owner.
BEGIN;
SET LOCAL lock_timeout = '5s';
CREATE INDEX IF NOT EXISTS ready_deadline ON deliveries (deadline, id) WHERE state = 'ready';
CREATE INDEX IF NOT EXISTS ready_budget ON deliveries (claim_count) WHERE state = 'ready';
COMMIT;
