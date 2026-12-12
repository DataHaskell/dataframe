#!/usr/bin/env bash
# Ephemeral PostgreSQL for the runnable README (docs/base_scripts/base_readme.md).
# Spins up a throwaway cluster, loads the artists/albums tables from the SQLite
# fixture, and is idempotent. Tear down with scripts/pg-teardown.sh.
# Run from the dataframe-persistent/ directory (paths are relative to it).
#
# Requires PostgreSQL server/client binaries (e.g. `sudo apt-get install postgresql`
# on Debian/Ubuntu or `brew install postgresql@16` on macOS) and `sqlite3`.
set -euo pipefail

PGDATA="${PGDATA:-/tmp/df-persistent-pg}"
PGPORT="${PGPORT:-54329}"
PGLOG="${PGLOG:-/tmp/df-persistent-pg.log}"

# Locate PostgreSQL binaries if initdb/pg_ctl aren't already on PATH
# (Debian/Ubuntu install them under /usr/lib/postgresql/<ver>/bin;
# Homebrew installs them under /opt/homebrew/opt/postgresql*/bin).
if ! command -v initdb >/dev/null 2>&1 || ! command -v pg_ctl >/dev/null 2>&1; then
    pg_bin=""
    for dir in \
        /usr/lib/postgresql/*/bin \
        /usr/pgsql-*/bin \
        /opt/homebrew/opt/postgresql@*/bin \
        /opt/homebrew/opt/postgresql/bin \
        /usr/local/opt/postgresql@*/bin \
        /usr/local/opt/postgresql/bin
    do
        if [ -x "$dir/initdb" ] && [ -x "$dir/pg_ctl" ]; then
            pg_bin="$dir"
        fi
    done
    if [ -n "$pg_bin" ]; then
        PATH="$pg_bin:$PATH"
        export PATH
    fi
fi

missing=()
for cmd in initdb pg_ctl createdb psql sqlite3; do
    if ! command -v "$cmd" >/dev/null 2>&1; then
        missing+=("$cmd")
    fi
done
if [ "${#missing[@]}" -gt 0 ]; then
    echo "pg-setup.sh: missing required command(s): ${missing[*]}" >&2
    echo "Install PostgreSQL and sqlite3 (e.g. 'sudo apt-get install postgresql sqlite3' or 'brew install postgresql@16 sqlite')." >&2
    exit 1
fi

pg_ctl -D "$PGDATA" stop >/dev/null 2>&1 || true
rm -rf "$PGDATA"

if ! initdb -D "$PGDATA" -U postgres --locale=C -E UTF-8 >"$PGLOG" 2>&1; then
    echo "pg-setup.sh: initdb failed:" >&2
    cat "$PGLOG" >&2
    exit 1
fi

# Put Unix sockets in $PGDATA so non-root users don't need write access to /var/run/postgresql.
if ! pg_ctl -D "$PGDATA" -o "-p $PGPORT -k $PGDATA" -l "$PGLOG" -w start >/dev/null 2>&1; then
    echo "pg-setup.sh: pg_ctl start failed:" >&2
    cat "$PGLOG" >&2
    exit 1
fi

createdb -h localhost -p "$PGPORT" -U postgres chinook

sqlite3 data/chinook.db -csv "SELECT ArtistId,Name FROM artists"        > /tmp/df-artists.csv
sqlite3 data/chinook.db -csv "SELECT AlbumId,Title,ArtistId FROM albums" > /tmp/df-albums.csv

psql -h localhost -p "$PGPORT" -U postgres chinook -q -v ON_ERROR_STOP=1 >/dev/null <<'SQL'
CREATE TABLE artists ("ArtistId" int PRIMARY KEY, "Name" text);
CREATE TABLE albums  ("AlbumId" int PRIMARY KEY, "Title" text NOT NULL, "ArtistId" int NOT NULL);
\copy artists ("ArtistId","Name")            FROM '/tmp/df-artists.csv' CSV
\copy albums  ("AlbumId","Title","ArtistId") FROM '/tmp/df-albums.csv'  CSV
SQL

echo "postgres ready on port $PGPORT (db chinook: artists + albums)"
