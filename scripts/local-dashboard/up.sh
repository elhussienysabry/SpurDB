#!/usr/bin/env bash
# Copyright 2026 Onehouse, Inc.
# SPDX-License-Identifier: Apache-2.0

# Local trace explorer: one spurdb runs writes, Flight SQL and the dashboard.
#
#   bash scripts/local-dashboard/up.sh [iceberg|parquet|iceberg-rest] [--traces-dir DIRECTORY] [--check]
#
# iceberg (the default) uses spurdb's defaults: a sqlite catalog in the storage path; iceberg-sql is an alias.
# Runs in the foreground until Ctrl-C; --check exits after the UI smoke check.
set -euo pipefail

MODE=iceberg
TRACES_DIR=
HOLD=1
usage() { echo "usage: up.sh [iceberg|parquet|iceberg-rest] [--traces-dir DIRECTORY] [--check]"; }
while [ "$#" -gt 0 ]; do
  case $1 in
    parquet|iceberg|iceberg-rest) MODE=$1; shift ;;
    iceberg-sql) MODE=iceberg; shift ;;
    --traces-dir) [ "$#" -ge 2 ] || { usage >&2; exit 2; }; TRACES_DIR=$2; shift 2 ;;
    --check) HOLD=0; shift ;;
    --help|-h) usage; exit 0 ;;
    *) usage >&2; exit 2 ;;
  esac
done
HERE=$(cd "$(dirname "$0")" && pwd)
PORT=${LOCAL_DASHBOARD_PORT:-24318}  # write P, read P+1, read metrics P+2, dashboard metrics P+3, REST P+4, gRPC P+5
UI_ADDR=${LOCAL_DASHBOARD_ADDR:-127.0.0.1:8080}  # dashboard/vite.config.ts proxies /api here
TRICKLE=${LOCAL_DASHBOARD_TRICKLE:-0}            # >0: post a new synthetic trace every N seconds
fail() { echo "FAIL: $*" >&2; [ -z "${W:-}" ] || echo "logs: $W" >&2; exit 1; }
need() { command -v "$1" >/dev/null || fail "missing $1 — install: $2"; }
need git "your package manager"; need cargo "https://rustup.rs"; need curl "your package manager"; need jq "https://jqlang.org/download/"
need npm "https://nodejs.org"; need openssl "your package manager"
[ "$MODE" = iceberg-rest ] && need docker "https://docs.docker.com/get-docker/"
[[ "$TRICKLE" =~ ^[0-9]+$ ]] || fail "LOCAL_DASHBOARD_TRICKLE must be a non-negative integer"
ROOT=$(git -C "$HERE" rev-parse --show-toplevel)
if [ -n "$TRACES_DIR" ]; then
  [ -d "$TRACES_DIR" ] || fail "not a trace directory: $TRACES_DIR"
  TRACES_DIR=$(cd "$TRACES_DIR" && pwd -P)
  bash "$HERE/upload.sh" --validate-only "$TRACES_DIR"
fi
W=$(cd "$(mktemp -d "${TMPDIR:-/tmp}/spurdb-dashboard.XXXX")" && pwd -P)
PIDS=()
cleanup() {
  for p in "${PIDS[@]:-}"; do [ -n "$p" ] && kill "$p" 2>/dev/null && wait "$p" 2>/dev/null; done
  [ "$MODE" = iceberg-rest ] && docker rm -f "spurdb-dashboard-rest-$PORT" >/dev/null 2>&1
  return 0
}
trap cleanup EXIT
trap 'exit 130' INT TERM  # so EXIT cleanup runs on Ctrl-C and kill
wait_http() { for _ in $(seq 1 150); do curl -fs -o /dev/null "$1" && return 0; sleep 0.2; done; fail "$1 never came up"; }

cd "$ROOT"
# The binary embeds dashboard/dist at compile time (release); debug reads it from disk. Build it first either way.
[ -d dashboard/node_modules ] || npm --prefix dashboard ci --silent
npm --prefix dashboard run build --silent >"$W/npm.log" 2>&1 || fail "frontend build: $(tail -5 "$W/npm.log")"
# Shared target dir: always rebuild here, a binary there may be another checkout's.
cargo build -q --no-default-features --features duckdb-bundled,dashboard,grpc --bin spurdb
BIN=$(cargo metadata --format-version 1 --no-deps | jq -er '.target_directory')/debug

# Tables go under $STORE/default_db/traces/traces_table.
cd "$W"
STORE="$W/store"
case $MODE in
  parquet) SINK_ENV=(SPURDB_TABLE_FORMAT=parquet) ;;
  iceberg) SINK_ENV=(SPURDB_ICEBERG_COMMIT_INTERVAL_MS=500) ;;
  iceberg-rest)
    docker info >/dev/null 2>&1 || fail "Docker is not running; ask before starting it"
    mkdir -p "$W/wh" && chmod 777 "$W/wh"
    docker run -d --rm --name "spurdb-dashboard-rest-$PORT" -p "$((PORT + 4)):8181" -v "$W/wh:$W/wh" \
      -e CATALOG_WAREHOUSE="file://$W/wh" apache/iceberg-rest-fixture >/dev/null
    wait_http "http://127.0.0.1:$((PORT + 4))/v1/config"
    STORE="$W/wh"
    SINK_ENV=(SPURDB_ICEBERG_CATALOG=rest
              SPURDB_ICEBERG_CATALOG_URI="http://127.0.0.1:$((PORT + 4))"
              SPURDB_ICEBERG_COMMIT_INTERVAL_MS=500) ;;
esac

env SPURDB_WRITER_HOST="127.0.0.1:$PORT" SPURDB_GRPC_ADDR="127.0.0.1:$((PORT + 5))" \
  SPURDB_QUERY_HOST="127.0.0.1:$((PORT + 1))" SPURDB_QUERY_METRICS_HOST="127.0.0.1:$((PORT + 2))" \
  SPURDB_DASHBOARD_HOST="$UI_ADDR" SPURDB_DASHBOARD_METRICS_ADDR="127.0.0.1:$((PORT + 3))" \
  "${SINK_ENV[@]}" "$BIN/spurdb" start-server --storage-path "$STORE" >"$W/server.log" 2>&1 &
PIDS+=($!)
wait_http "http://127.0.0.1:$PORT/health"
# All listeners start together, including on an empty table.
UPLOAD="$HERE/upload.sh"
seed_trace() {
  local start end trace span
  start=$(($(date +%s) - 2)); end=$((start + 1))
  trace=$(openssl rand -hex 16); span=$(openssl rand -hex 8)
  printf '{"resourceSpans":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"local-dashboard"}}]},"scopeSpans":[{"spans":[{"traceId":"%s","spanId":"%s","name":"local-dashboard-smoke","startTimeUnixNano":"%s000000000","endTimeUnixNano":"%s000000000","attributes":[{"key":"gen_ai.operation.name","value":{"stringValue":"invoke_agent"}}]}]}]}]}\n' "$trace" "$span" "$start" "$end" > "$W/seed.json"
  bash "$UPLOAD" --url "http://127.0.0.1:$PORT" "$W/seed.json"
}
if [ -n "$TRACES_DIR" ]; then
  bash "$UPLOAD" --url "http://127.0.0.1:$PORT" "$TRACES_DIR"
else
  seed_trace
fi

wait_http "http://127.0.0.1:$((PORT + 3))/health"
curl -fs "http://$UI_ADDR/" > "$W/index.html" || fail "UI frontend is unavailable"

# Smoke: list traces as a browser would.
traces_count() {
  curl -fs "http://$UI_ADDR/api/traces" | jq -er '.rows | length'
}
n=$(traces_count) || fail "/api/traces: $(tail -3 "$W/server.log")"
if [ -z "$TRACES_DIR" ]; then
  for _ in $(seq 1 75); do
    [ "$n" -gt 0 ] && break
    sleep 0.2
    n=$(traces_count) || fail "/api/traces failed"
  done
  [ "$n" -gt 0 ] || fail "/api/traces returned no synthetic trace"
else
  echo "Uploaded directory traces retain their timestamps; select the matching time range in the UI."
fi

if [ "$TRICKLE" -gt 0 ]; then
  (while sleep "$TRICKLE"; do seed_trace >>"$W/trickle.log" 2>&1; done) &
  PIDS+=($!)
fi

cat <<EOF
UP $MODE  ($n traces on the first page)
  UI        http://$UI_ADDR
  write    http://127.0.0.1:$PORT/v1/traces    (bash $UPLOAD --url http://127.0.0.1:$PORT FILE_OR_DIRECTORY)
  ADBC      grpc://127.0.0.1:$((PORT + 1))   table traces
  logs/data $W
EOF
if [ "$HOLD" != 1 ]; then
  echo "PASS $MODE local UI launcher"
  exit 0
fi
echo "Ctrl-C stops everything."
wait "${PIDS[0]}"
