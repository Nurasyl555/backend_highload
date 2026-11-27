-- Run with: psql -U taskuser -d tasktracker -f sql/04_explain_queries.sql

-- 1. Hot list query with partition pruning + keyset pagination + Index Only Scan
EXPLAIN (ANALYZE, BUFFERS)
SELECT id, user_id, title, status, priority, deadline, version, created_at, updated_at
FROM tasks
WHERE user_id = 4217
  AND status = 1
  AND created_at >= '2026-11-01 00:00:00+00'
  AND created_at < '2026-12-01 00:00:00+00'
  AND (deadline, id) > ('2026-11-05 00:00:00+00', 0)
ORDER BY deadline ASC, id ASC
LIMIT 20;

-- 2. Partial index check for active tasks (status IN (1, 2))
EXPLAIN (ANALYZE, BUFFERS)
SELECT id, title, deadline
FROM tasks
WHERE user_id = 4217
  AND status IN (1, 2)
ORDER BY deadline ASC
LIMIT 20;

-- 3. Check unused indexes (write amplification audit)
SELECT relname, indexrelname, idx_scan, pg_size_pretty(pg_relation_size(indexrelid)) AS idx_size
FROM pg_stat_user_indexes
ORDER BY idx_scan ASC;

-- 4. Inspect active backends and replication lag
SELECT state, count(*) FROM pg_stat_activity WHERE datname = current_database() GROUP BY state;
SELECT application_name, state, write_lag, flush_lag, replay_lag FROM pg_stat_replication;
