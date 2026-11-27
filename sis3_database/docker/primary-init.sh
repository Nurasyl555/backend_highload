#!/bin/sh
set -e

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL
    CREATE ROLE replicator WITH REPLICATION LOGIN PASSWORD 'replicator_pass';
    CREATE EXTENSION IF NOT EXISTS pg_stat_statements;

    -- Production timeouts per role (Lecture 6)
    ALTER ROLE taskuser SET statement_timeout = '2s';
    ALTER ROLE taskuser SET lock_timeout = '500ms';
    ALTER ROLE taskuser SET idle_in_transaction_session_timeout = '10s';
EOSQL

cat >> "$PGDATA/pg_hba.conf" <<EOF
host replication replicator 0.0.0.0/0 scram-sha-256
host all taskuser 0.0.0.0/0 scram-sha-256
EOF
