#!/bin/sh
# Inventory REPLICA: on the first start take a base backup from the primary
# (-R writes standby.signal + primary_conninfo), then run as a hot standby that
# streams WAL from the primary and serves read-only queries.
set -e
PGDATA="${PGDATA:-/var/lib/postgresql/data}"
if [ ! -s "$PGDATA/PG_VERSION" ]; then
  echo "replica: waiting for primary $PRIMARY_HOST ..."
  until pg_isready -h "$PRIMARY_HOST" -p 5432 >/dev/null 2>&1; do sleep 1; done
  echo "replica: pg_basebackup from $PRIMARY_HOST"
  PGPASSWORD=replicator pg_basebackup -h "$PRIMARY_HOST" -U replicator -D "$PGDATA" -R -X stream
  chmod 700 "$PGDATA"
fi
exec postgres -c hot_standby=on
