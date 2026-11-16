ALTER TABLE tasks
ADD COLUMN attempts INT NOT NULL DEFAULT 0,
ADD COLUMN available_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
ADD COLUMN last_error TEXT,
ADD COLUMN last_attempt_at TIMESTAMPTZ;

CREATE INDEX idx_tasks_claim ON tasks (available_at, created_at, id)
WHERE status IN ('pending', 'retry_wait');
