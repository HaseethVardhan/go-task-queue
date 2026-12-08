ALTER TABLE tasks
ADD COLUMN idempotency_key TEXT,
ADD CONSTRAINT uq_tasks_idempotency_key UNIQUE (idempotency_key);
