#!/bin/sh
set -eu
tool=${0##*/}
case "$tool" in
  pg_dump|pg_restore) ;;
  *) exit 2 ;;
esac
exec docker exec -i -e PGHOST -e PGPORT -e PGUSER -e PGPASSWORD -e PGDATABASE \
  "${SYNC_PG_CONTAINER:?Set the PostgreSQL service container ID}" "$tool" "$@"
