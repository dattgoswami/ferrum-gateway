#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

REQUESTS="${FGW_LOAD_REQUESTS:-200}"
CONCURRENCY="${FGW_LOAD_CONCURRENCY:-20}"
CONFIG="${FGW_LOAD_CONFIG:-config/gateway.example.toml}"
DATA_URL="${FGW_LOAD_DATA_URL:-http://127.0.0.1:8080}"
ADMIN_URL="${FGW_LOAD_ADMIN_URL:-http://127.0.0.1:8081}"
TARGET_PATH="${FGW_LOAD_TARGET_PATH:-/api/echo}"
WAIT_SECONDS="${FGW_LOAD_WAIT_SECONDS:-90}"
LOG_DIR="${FGW_LOAD_LOG_DIR:-$(mktemp -d "${TMPDIR:-/tmp}/ferrum-load.XXXXXX")}"

if ! [[ "$REQUESTS" =~ ^[0-9]+$ ]] || (( REQUESTS < 1 )); then
  echo "FGW_LOAD_REQUESTS must be a positive integer" >&2
  exit 2
fi

if ! [[ "$CONCURRENCY" =~ ^[0-9]+$ ]] || (( CONCURRENCY < 1 )); then
  echo "FGW_LOAD_CONCURRENCY must be a positive integer" >&2
  exit 2
fi

pids=()

cleanup() {
  local status=$?
  local pid
  for pid in "${pids[@]:-}"; do
    if kill -0 "$pid" 2>/dev/null; then
      kill "$pid" 2>/dev/null || true
    fi
  done
  local deadline=$((SECONDS + 5))
  while (( SECONDS < deadline )); do
    local any_alive=0
    for pid in "${pids[@]:-}"; do
      if kill -0 "$pid" 2>/dev/null; then
        any_alive=1
        break
      fi
    done
    [[ "$any_alive" -eq 0 ]] && break
    sleep 0.2
  done
  for pid in "${pids[@]:-}"; do
    if kill -0 "$pid" 2>/dev/null; then
      kill -9 "$pid" 2>/dev/null || true
    fi
  done
  for pid in "${pids[@]:-}"; do
    wait "$pid" 2>/dev/null || true
  done
  if [[ "$status" -ne 0 ]]; then
    echo
    echo "Load test failed. Logs are in: $LOG_DIR" >&2
    for log in "$LOG_DIR"/*.log; do
      [[ -f "$log" ]] || continue
      echo "--- tail: $(basename "$log") ---" >&2
      tail -n 80 "$log" >&2 || true
    done
  else
    echo "Logs are in: $LOG_DIR"
  fi
}
trap cleanup EXIT INT TERM

need() {
  command -v "$1" >/dev/null 2>&1 || {
    echo "missing required command: $1" >&2
    exit 2
  }
}

start_service() {
  local name="$1"
  shift
  echo "starting $name"
  "$@" >"$LOG_DIR/$name.log" 2>&1 &
  pids+=("$!")
}

wait_http() {
  local name="$1"
  local url="$2"
  local deadline=$((SECONDS + WAIT_SECONDS))
  while (( SECONDS < deadline )); do
    if curl -fsS "$url" >/dev/null 2>&1; then
      echo "$name ready: $url"
      return 0
    fi
    sleep 1
  done
  echo "timed out waiting for $name at $url" >&2
  return 1
}

need cargo
need curl

mkdir -p "$LOG_DIR"

echo "Ferrum Gateway HTTP smoke load test"
echo "requests: $REQUESTS"
echo "concurrency: $CONCURRENCY"
echo "target: $DATA_URL$TARGET_PATH"
echo "config: $CONFIG"
echo "logs: $LOG_DIR"
echo

start_service mock-upstream cargo run -p mock-upstream
wait_http mock-upstream "http://127.0.0.1:9090/healthz"

start_service ferrum-gateway cargo run -p ferrum-gateway-server -- --config "$CONFIG"
wait_http ferrum-gateway "$ADMIN_URL/healthz"

status_dir="$LOG_DIR/status"
mkdir -p "$status_dir"

start_s="$(date +%s)"
worker_pids=()
for worker in $(seq 1 "$CONCURRENCY"); do
  (
    i="$worker"
    while (( i <= REQUESTS )); do
      curl -sS -o /dev/null -w "%{http_code}\n" "$DATA_URL$TARGET_PATH" || echo "curl_error"
      i=$((i + CONCURRENCY))
    done
  ) >"$status_dir/worker-$worker.txt" &
  worker_pids+=("$!")
done

for pid in "${worker_pids[@]}"; do
  wait "$pid"
done
end_s="$(date +%s)"

statuses="$LOG_DIR/statuses.txt"
cat "$status_dir"/worker-*.txt >"$statuses"
total="$(wc -l <"$statuses" | tr -d '[:space:]')"
ok="$(grep -c '^200$' "$statuses" || true)"
duration_ms=$(((end_s - start_s) * 1000))
if (( duration_ms == 0 )); then
  duration_ms=1
fi

echo
echo "status counts:"
sort "$statuses" | uniq -c | sed 's/^/  /'
echo
echo "sent: $total"
echo "200 responses: $ok"
echo "duration_ms: $duration_ms"

if [[ "$total" != "$REQUESTS" ]] || [[ "$ok" != "$REQUESTS" ]]; then
  echo "expected all $REQUESTS requests to return HTTP 200" >&2
  exit 1
fi
