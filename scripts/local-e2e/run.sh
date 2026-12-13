#!/usr/bin/env bash
# Copyright 2026 Onehouse, Inc.
# SPDX-License-Identifier: Apache-2.0

# One local flow end to end: build, write traces.json, read it back, stop.
#
#   bash scripts/local-e2e/run.sh parquet|iceberg|iceberg-rest
#
# iceberg uses the defaults (sqlite catalog in the storage path); iceberg-sql is an alias.
# Exits non-zero unless every check passes. Data is left in $W for inspection.
set -euo pipefail

MODE=${1:?usage: run.sh parquet|iceberg|iceberg-rest}
case $MODE in parquet|iceberg|iceberg-rest) ;; iceberg-sql) MODE=iceberg ;; *) echo "unknown mode: $MODE" >&2; exit 2 ;; esac
HERE=$(cd "$(dirname "$0")" && pwd)
PORT=${LOCAL_E2E_PORT:-14318}
READ_PORT=$((PORT + 1))
METRICS_PORT=$((PORT + 2))
REST_PORT=$((PORT + 3))
GRPC_PORT=$((PORT + 6))
fail() { echo "FAIL: $*" >&2; [ -z "${W:-}" ] || echo "logs: $W" >&2; exit 1; }
need() { command -v "$1" >/dev/null || fail "missing $1 — install: $2"; }
need git "your package manager"; need cargo "https://rustup.rs"; need curl "your package manager"; need python3 "your package manager"
need uv "https://docs.astral.sh/uv/"
[ "$MODE" = iceberg-rest ] && need docker "https://docs.docker.com/get-docker/"
ROOT=$(git -C "$HERE" rev-parse --show-toplevel)
# Realpath: Docker bind-mounts it, and the REST catalog writes the same path back into metadata.
W=$(cd "$(mktemp -d "${TMPDIR:-/tmp}/spurdb-e2e.XXXX")" && pwd -P)
PIDS=()
cleanup() {
  for p in "${PIDS[@]:-}"; do [ -n "$p" ] && kill "$p" 2>/dev/null && wait "$p" 2>/dev/null; done
  [ "$MODE" = iceberg-rest ] && docker rm -f "spurdb-e2e-rest-$PORT" >/dev/null 2>&1
  return 0
}
trap cleanup EXIT
wait_http() { for _ in $(seq 1 100); do curl -fs -o /dev/null "$1" && return 0; sleep 0.2; done; fail "$1 never came up"; }

# Shared target dir: a binary there may come from another checkout, so always rebuild here.
cd "$ROOT"
cargo build -q --no-default-features --features "${LOCAL_E2E_READ_FEATURES:-duckdb-bundled},dashboard,grpc" --bin spurdb
BIN=$(cargo metadata --format-version 1 --no-deps | python3 -c 'import json,sys;print(json.load(sys.stdin)["target_directory"])')/debug

# Tables go under $STORE/default_db/traces/traces_table.
cd "$W"
STORE="$W/store"
SINK_ENV=()
case $MODE in
  parquet) SINK_ENV=(SPURDB_TABLE_FORMAT=parquet) ;;
  iceberg) SINK_ENV=(SPURDB_ICEBERG_COMMIT_INTERVAL_MS=500) ;;
  iceberg-rest)
    docker info >/dev/null 2>&1 || fail "Docker is not running; ask before starting it"
    mkdir -p "$W/wh" && chmod 777 "$W/wh"
    docker run -d --rm --name "spurdb-e2e-rest-$PORT" -p "$REST_PORT:8181" -v "$W/wh:$W/wh" \
      -e CATALOG_WAREHOUSE="file://$W/wh" apache/iceberg-rest-fixture >/dev/null
    wait_http "http://127.0.0.1:$REST_PORT/v1/config"
    STORE="$W/wh"
    SINK_ENV=(SPURDB_ICEBERG_CATALOG=rest
              SPURDB_ICEBERG_CATALOG_URI="http://127.0.0.1:$REST_PORT"
              SPURDB_ICEBERG_COMMIT_INTERVAL_MS=500) ;;
esac

# A 200 means the rows are durable. Parquet reads them at once; Iceberg
# (ack-on-write by default) must show them within one commit interval (500 ms here).
env SPURDB_WRITER_HOST="127.0.0.1:$PORT" SPURDB_GRPC_ADDR="127.0.0.1:$GRPC_PORT" \
  "${SINK_ENV[@]}" "$BIN/spurdb" start-server --storage-path "$STORE" --services writer > "$W/server.log" 2>&1 &
PIDS+=($!)
wait_http "http://127.0.0.1:$PORT/health"

code=$(curl -s -o "$W/write.out" -w '%{http_code}' \
  -H 'Content-Type: application/json' --data-binary @"$HERE/traces.json" "http://127.0.0.1:$PORT/v1/traces")
[ "$code" = 200 ] || fail "write returned $code: $(cat "$W/write.out")"
ACKED=$(python3 -c 'import time;print(time.time())')
echo "write: 200"

TABLE="$STORE/default_db/traces/traces_table"
[ -d "$TABLE" ] || fail "no table directory at $TABLE"
if [ "$MODE" = parquet ]; then
  dirs=$(cd "$TABLE" && { ls -d date=* 2>/dev/null || true; } | tr '\n' ' ')
  [ "$dirs" = "date=2026-02-10 date=2026-02-11 " ] || fail "partitions: $dirs"
  echo "partitions: $dirs"
else
  dirs=$({ find "$STORE" -type d -name 'start_time_day=*' 2>/dev/null || true; } | sed 's|.*/||' | sort -u | tr '\n' ' ')
  [ "$dirs" = "start_time_day=2026-02-10 start_time_day=2026-02-11 " ] || fail "partitions: $dirs"
  echo "partitions: $dirs"
fi

# Direct read: the files on disk, no spurdb code involved.
if [ "$MODE" = parquet ]; then SRC="read_parquet('$TABLE/date=*/traces-*.parquet', hive_partitioning = false)"
else SRC="iceberg_scan('$(find "$STORE" -name '*.metadata.json' | sort | tail -1)')"; fi
direct_read() { uv run -q --no-project --with duckdb python -I -c "
import duckdb, sys
c = duckdb.connect(); c.sql('INSTALL iceberg; LOAD iceberg')
print(c.sql(sys.argv[1]).fetchall())" \
  "SELECT count(*), count(DISTINCT CAST(start_time AS DATE)) FROM $1" 2>"$W/duckdb.err" | tail -1; }
if [ "$MODE" = parquet ]; then direct=$(direct_read "$SRC")
else
  # Each try re-resolves the newest metadata, so the background commit is picked up.
  for _ in $(seq 1 20); do
    direct=$(direct_read "iceberg_scan('$(find "$STORE" -name '*.metadata.json' | sort | tail -1)')")
    [ "$direct" = "[(3, 2)]" ] && break; sleep 0.25
  done
  meta=$(find "$STORE" -name '*.metadata.json' | sort | tail -1)
  echo "snapshot committed $(python3 -c "import os,sys;print(round(os.path.getmtime(sys.argv[1])-$ACKED,2))" "$meta") s after the ack"
fi
echo "direct: (rows, utc days) = $direct"
[ "$direct" = "[(3, 2)]" ] || fail "direct read: $direct $(tail -3 "$W/duckdb.err")"

# The query service serves Flight SQL and the dashboard together.
env SPURDB_QUERY_HOST="127.0.0.1:$READ_PORT" SPURDB_QUERY_METRICS_HOST="127.0.0.1:$METRICS_PORT" \
  SPURDB_DASHBOARD_HOST="127.0.0.1:$((PORT + 4))" SPURDB_DASHBOARD_METRICS_ADDR="127.0.0.1:$((PORT + 5))" \
  "${SINK_ENV[@]}" "$BIN/spurdb" start-server --storage-path "$STORE" --services query_service > "$W/read.log" 2>&1 &
PIDS+=($!)
wait_http "http://127.0.0.1:$METRICS_PORT/health"
q() { uv run -q --no-project --with adbc-driver-flightsql --with pyarrow python -I -W ignore -c "
import sys, adbc_driver_flightsql.dbapi as f
with f.connect(sys.argv[1]) as c, c.cursor() as k:
    k.execute(sys.argv[2]); print(k.fetchall())" "grpc://127.0.0.1:$READ_PORT" "$@" 2>&1 | tail -1; }
rows=$(q "SELECT count(*) FROM traces")
echo "query service: $rows"
[ "$rows" = "[(3,)]" ] || fail "read path: $rows"

echo "PASS $MODE  (data: $W)"
