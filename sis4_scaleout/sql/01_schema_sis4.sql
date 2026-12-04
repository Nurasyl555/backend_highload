-- SIS #4 Schema: Tuned Partitioned Tasks + Outbox + Idempotent Consumer + Audit Log
DROP TABLE IF EXISTS task_audit_log CASCADE;
DROP TABLE IF EXISTS processed_events CASCADE;
DROP TABLE IF EXISTS outbox_events CASCADE;
DROP TABLE IF EXISTS idempotency_keys CASCADE;
DROP TABLE IF EXISTS tasks CASCADE;
DROP TABLE IF EXISTS users CASCADE;

CREATE TABLE users (
    id BIGSERIAL PRIMARY KEY,
    email VARCHAR(255) NOT NULL UNIQUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE tasks (
    id BIGSERIAL,
    user_id BIGINT NOT NULL REFERENCES users(id),
    title VARCHAR(255) NOT NULL,
    description TEXT,
    status SMALLINT NOT NULL DEFAULT 1,
    priority SMALLINT NOT NULL DEFAULT 2,
    deadline TIMESTAMPTZ NOT NULL,
    version INT NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (id, created_at)
) PARTITION BY RANGE (created_at);

CREATE TABLE tasks_2026_09 PARTITION OF tasks
    FOR VALUES FROM ('2026-09-01 00:00:00+00') TO ('2026-10-01 00:00:00+00');

CREATE TABLE tasks_2026_10 PARTITION OF tasks
    FOR VALUES FROM ('2026-10-01 00:00:00+00') TO ('2026-11-01 00:00:00+00');

CREATE TABLE tasks_2026_11 PARTITION OF tasks
    FOR VALUES FROM ('2026-11-01 00:00:00+00') TO ('2026-12-01 00:00:00+00');

CREATE TABLE tasks_2026_12 PARTITION OF tasks
    FOR VALUES FROM ('2026-12-01 00:00:00+00') TO ('2027-01-01 00:00:00+00');

CREATE TABLE tasks_default PARTITION OF tasks DEFAULT;

-- 1. Covering index for hot list query (Index Only Scan + Leftmost Prefix)
CREATE INDEX idx_tasks_user_status_deadline
    ON tasks (user_id, status, deadline ASC, id ASC)
    INCLUDE (title, priority, version, created_at, updated_at);

-- 2. Partial index for active dashboard tasks (TODO=1, IN_PROGRESS=2)
CREATE INDEX idx_tasks_active_deadline
    ON tasks (user_id, deadline ASC)
    WHERE status IN (1, 2);

CREATE TABLE idempotency_keys (
    key UUID PRIMARY KEY,
    user_id BIGINT NOT NULL,
    response_code INT NOT NULL,
    response_body JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Transactional Outbox (Lecture 9: atomic write with business row, no dual write)
CREATE TABLE outbox_events (
    id UUID PRIMARY KEY,
    aggregate_id TEXT NOT NULL,
    event_type VARCHAR(64) NOT NULL,
    payload JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    sent_at TIMESTAMPTZ
);

CREATE INDEX idx_outbox_unsent
    ON outbox_events (created_at ASC)
    WHERE sent_at IS NULL;

-- Idempotent Consumer deduplication table (Lecture 9: ON CONFLICT DO NOTHING in same TX)
CREATE TABLE processed_events (
    event_id UUID PRIMARY KEY,
    event_type VARCHAR(64) NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Downstream side effect written atomically with processed_events
CREATE TABLE task_audit_log (
    id BIGSERIAL PRIMARY KEY,
    event_id UUID NOT NULL UNIQUE,
    task_id BIGINT NOT NULL,
    user_id BIGINT NOT NULL,
    event_type VARCHAR(64) NOT NULL,
    payload JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
