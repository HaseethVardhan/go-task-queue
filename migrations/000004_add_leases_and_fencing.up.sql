ALTER TABLE tasks
ADD COLUMN worker_id TEXT,
ADD COLUMN lease_expires_at TIMESTAMPTZ,
ADD COLUMN fencing_token BIGINT NOT NULL DEFAULT 0;

CREATE INDEX idx_tasks_expired_leases ON tasks (lease_expires_at, created_at, id)
WHERE status = 'processing';
