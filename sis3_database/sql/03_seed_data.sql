-- Seed 20,000 users and 500,000 tasks across Sep-Dec 2026
SET statement_timeout = '120s';

INSERT INTO users (email)
SELECT 'user_' || g || '@tasktracker.kz'
FROM generate_series(1, 20000) AS g
ON CONFLICT (email) DO NOTHING;

INSERT INTO tasks (user_id, title, description, status, priority, deadline, version, created_at, updated_at)
SELECT
    1 + (g % 20000),
    'Task #' || g,
    'Detailed benchmark payload description for task ' || g,
    (1 + (g % 4))::smallint,
    (1 + (g % 3))::smallint,
    TIMESTAMP WITH TIME ZONE '2026-09-01 00:00:00+00'
        + ((g % 120) || ' days')::interval
        + ((g % 86400) || ' seconds')::interval,
    1,
    TIMESTAMP WITH TIME ZONE '2026-09-01 00:00:00+00'
        + ((g % 110) || ' days')::interval,
    TIMESTAMP WITH TIME ZONE '2026-09-01 00:00:00+00'
        + ((g % 110) || ' days')::interval
FROM generate_series(1, 500000) AS g;

VACUUM ANALYZE users;
VACUUM ANALYZE tasks;
RESET statement_timeout;
