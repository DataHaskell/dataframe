#!/usr/bin/env bash
# Stop and remove the ephemeral PostgreSQL started by scripts/pg-setup.sh.
set -euo pipefail

PGDATA="${PGDATA:-/tmp/df-persistent-pg}"
PGLOG="${PGLOG:-/tmp/df-persistent-pg.log}"

if ! command -v pg_ctl >/dev/null 2>&1; then
    for dir in \
        /usr/lib/postgresql/*/bin \
        /usr/pgsql-*/bin \
        /opt/homebrew/opt/postgresql@*/bin \
        /opt/homebrew/opt/postgresql/bin \
        /usr/local/opt/postgresql@*/bin \
        /usr/local/opt/postgresql/bin
    do
        if [ -x "$dir/pg_ctl" ]; then
            PATH="$dir:$PATH"
            export PATH
        fi
    done
fi

if command -v pg_ctl >/dev/null 2>&1; then
    pg_ctl -D "$PGDATA" stop >/dev/null 2>&1 || true
fi
rm -rf "$PGDATA" "$PGLOG" /tmp/df-artists.csv /tmp/df-albums.csv
echo "postgres stopped and removed"
