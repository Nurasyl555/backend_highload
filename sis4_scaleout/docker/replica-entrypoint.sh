#!/bin/sh
set -e

if [ ! -s "$PGDATA/PG_VERSION" ]; then
    echo "Initializing standby from pg-primary..."
    until pg_isready -h pg-primary -p 5432 -U taskuser; do
        sleep 1
    done

    rm -rf "$PGDATA"/*
    PGPASSWORD=replicator_pass pg_basebackup \
        -h pg-primary \
        -p 5432 \
        -U replicator \
        -D "$PGDATA" \
        -Fp -Xs -P -R

    chown -R postgres:postgres "$PGDATA"
    chmod 0700 "$PGDATA"
fi

exec docker-entrypoint.sh postgres \
    -c hot_standby=on \
    -c max_connections=100 \
    -c shared_buffers=256MB \
    -c work_mem=8MB \
    -c max_standby_streaming_delay=30s
