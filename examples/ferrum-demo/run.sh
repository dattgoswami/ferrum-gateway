#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT"

CONFIG="${FGW_DEMO_CONFIG:-config/ferrum-demo.local.toml}"
RUN_ID="${FGW_DEMO_RUN_ID:-run-demo-001}"
SESSION_ID="${FGW_DEMO_SESSION_ID:-session-demo-001}"
LOG_DIR="${FGW_DEMO_LOG_DIR:-$(mktemp -d "${TMPDIR:-/tmp}/ferrum-demo.XXXXXX")}"
WAIT_SECONDS="${FGW_DEMO_WAIT_SECONDS:-120}"

DATA_URL="http://127.0.0.1:8080"
ADMIN_URL="http://127.0.0.1:8081"
TOKENGATE_URL="http://127.0.0.1:9300"
MCP_UPSTREAM_URL="http://127.0.0.1:9400"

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
    echo "Demo failed. Logs are in: $LOG_DIR"
    for log in "$LOG_DIR"/*.log; do
      [[ -f "$log" ]] || continue
      echo
      echo "--- tail: $(basename "$log") ---"
      tail -n 80 "$log" || true
    done
  else
    echo
    echo "Demo complete. Logs are in: $LOG_DIR"
  fi
}
trap cleanup EXIT INT TERM

need() {
  command -v "$1" >/dev/null 2>&1 || {
    echo "missing required command: $1" >&2
    exit 1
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

assert_contains() {
  local haystack="$1"
  local needle="$2"
  local label="$3"
  if [[ "$haystack" != *"$needle"* ]]; then
    echo "assertion failed: expected $label to contain $needle" >&2
    echo "$haystack" >&2
    exit 1
  fi
}

print_header_value() {
  local file="$1"
  local header="$2"
  awk -v h="$(printf '%s' "$header" | tr '[:upper:]' '[:lower:]')" '
    BEGIN { FS=":" }
    {
      key=tolower($1)
      if (key == h) {
        sub(/^[^:]*:[[:space:]]*/, "", $0)
        gsub(/\r$/, "", $0)
        print $0
        exit
      }
    }
  ' "$file"
}

need cargo
need curl

mkdir -p "$LOG_DIR"
echo "Ferrum Gateway Phase 9 demo"
echo "config: $CONFIG"
echo "run_id: $RUN_ID"
echo "session_id: $SESSION_ID"
echo "logs: $LOG_DIR"
echo

start_service mock-llm-primary \
  cargo run -p mock-llm -- --bind 127.0.0.1:9201 --profile axon-local
start_service mock-llm-fallback \
  cargo run -p mock-llm -- --bind 127.0.0.1:9202 --profile mock-llm-secondary
start_service mock-tokengate \
  cargo run -p mock-tokengate -- --bind 127.0.0.1:9300
start_service mock-mcp \
  cargo run -p mock-mcp -- --bind 127.0.0.1:9400

wait_http mock-llm-primary "http://127.0.0.1:9201/healthz"
wait_http mock-llm-fallback "http://127.0.0.1:9202/healthz"
wait_http mock-tokengate "$TOKENGATE_URL/healthz"
wait_http mock-mcp "$MCP_UPSTREAM_URL/healthz"

start_service ferrum-gateway \
  cargo run -p ferrum-gateway-server -- --config "$CONFIG"
wait_http ferrum-gateway "$ADMIN_URL/healthz"

curl -fsS "$TOKENGATE_URL/_test/clear" >/dev/null || true
curl -fsS "$MCP_UPSTREAM_URL/_test/clear" >/dev/null || true

echo
echo "1) LLM ingress -> provider route -> usage event"
chat_headers="$LOG_DIR/chat.headers"
chat_body="$(
  curl -sS -D "$chat_headers" -X POST "$DATA_URL/v1/chat/completions" \
    -H 'content-type: application/json' \
    -H "x-ferrum-run-id: $RUN_ID" \
    -H "x-ferrum-session-id: $SESSION_ID" \
    -d '{"model":"axon-sim","messages":[{"role":"user","content":"Route one agent step through Ferrum Gateway."}]}'
)"
assert_contains "$chat_body" '"usage"' "chat response"
assert_contains "$chat_body" 'hello from axon-local' "chat response"
chat_provider="$(print_header_value "$chat_headers" "x-ferrum-upstream")"
chat_request_id="$(print_header_value "$chat_headers" "x-ferrum-request-id")"
echo "provider: ${chat_provider:-missing}"
echo "gateway_request_id: ${chat_request_id:-missing}"
echo "chat_response: $chat_body"

echo
echo "2) MCP allowed tool call -> policy allow -> upstream forward"
mcp_allow_headers="$LOG_DIR/mcp-allow.headers"
mcp_allow_body="$(
  curl -sS -D "$mcp_allow_headers" -X POST "$DATA_URL/mcp" \
    -H 'content-type: application/json' \
    -H "x-ferrum-run-id: $RUN_ID" \
    -H "x-ferrum-session-id: $SESSION_ID" \
    -d '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"coding/read_file","arguments":{"path":"src/lib.rs"}}}'
)"
assert_contains "$mcp_allow_body" 'ok: coding/read_file' "allowed MCP response"
echo "mcp_allowed_response: $mcp_allow_body"

echo
echo "3) MCP gated tool call -> approval required -> not forwarded"
mcp_gate_headers="$LOG_DIR/mcp-gate.headers"
mcp_gate_body="$(
  curl -sS -D "$mcp_gate_headers" -X POST "$DATA_URL/mcp" \
    -H 'content-type: application/json' \
    -H "x-ferrum-run-id: $RUN_ID" \
    -H "x-ferrum-session-id: $SESSION_ID" \
    -d '{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"coding/write_file","arguments":{"path":"demo.txt","content":"hello"}}}'
)"
assert_contains "$mcp_gate_body" '-32002' "gated MCP response"
echo "mcp_policy_response: $mcp_gate_body"

echo
echo "4) MCP protected path -> path guard -> not forwarded"
mcp_path_body="$(
  curl -sS -X POST "$DATA_URL/mcp" \
    -H 'content-type: application/json' \
    -H "x-ferrum-run-id: $RUN_ID" \
    -H "x-ferrum-session-id: $SESSION_ID" \
    -d '{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"coding/read_file","arguments":{"path":".env"}}}'
)"
assert_contains "$mcp_path_body" '-32003' "protected path MCP response"
echo "mcp_path_guard_response: $mcp_path_body"

echo
echo "5) Audit-style trail from local mocks and metrics"
usage_seen=""
for _ in $(seq 1 20); do
  usage_seen="$(curl -fsS "$TOKENGATE_URL/_test/seen")"
  if [[ "$usage_seen" == *"$RUN_ID"* ]]; then
    break
  fi
  sleep 0.25
done
assert_contains "$usage_seen" "$RUN_ID" "tokengate seen events"
assert_contains "$usage_seen" "$chat_request_id" "tokengate seen events"
echo "tokengate_usage_events: $usage_seen"

mcp_seen="$(curl -fsS "$MCP_UPSTREAM_URL/_test/seen")"
assert_contains "$mcp_seen" 'coding/read_file' "mock MCP seen requests"
if [[ "$mcp_seen" == *'coding/write_file'* || "$mcp_seen" == *'.env'* ]]; then
  echo "assertion failed: blocked MCP calls reached the upstream" >&2
  echo "$mcp_seen" >&2
  exit 1
fi
echo "mcp_upstream_seen: $mcp_seen"

metrics="$(curl -fsS "$ADMIN_URL/metrics")"
echo
echo "selected_metrics:"
printf '%s\n' "$metrics" | grep -E 'gateway_llm_tokens_total|gateway_metering_events_total|gateway_tool_policy_decisions_total|gateway_tool_calls_total' || true

echo
echo "run_trail:"
echo "- run_id=$RUN_ID session_id=$SESSION_ID"
echo "- ingress POST /v1/chat/completions -> route=agent-chat -> provider=${chat_provider:-missing}"
echo "- usage event -> mock-tokengate /v1/events -> request_id=${chat_request_id:-missing}"
echo "- allowed tool coding/read_file -> route=agent-tools -> mock-mcp forwarded"
echo "- gated tool coding/write_file -> approval_required -> upstream not called"
echo "- protected path .env -> protected_path -> upstream not called"
