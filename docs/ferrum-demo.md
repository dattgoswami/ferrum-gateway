# Ferrum Demo Slice

Phase 9 proves one local agent episode through Ferrum Gateway:

1. ingress request with `x-ferrum-run-id` and `x-ferrum-session-id`;
2. LLM route selection and OpenAI-compatible model call;
3. provider-reported usage event shipped to a tokengate-compatible sink;
4. MCP tool policy allow / approval / protected-path decisions;
5. an audit-style trail assembled from response headers, mock recorders,
   gateway metrics, and gateway logs.

The default flow uses only local mocks. No external network and no real
secrets are required.

## One-command local run

From `ferrum-gateway`:

```bash
bash examples/ferrum-demo/run.sh
```

The script starts:

| Service | Port | Purpose |
| --- | ---: | --- |
| `mock-llm` primary | 9201 | OpenAI-compatible chat provider |
| `mock-llm` fallback | 9202 | provider fallback target |
| `mock-tokengate` | 9300 | usage-event receiver |
| `mock-mcp` | 9400 | governed MCP upstream |
| `ferrum-gateway-server` | 8080 / 8081 | data plane / admin plane |

It then drives:

- `POST /v1/chat/completions` through route `agent-chat`;
- `POST /mcp` for allowed `coding/read_file`;
- `POST /mcp` for approval-required `coding/write_file`;
- `POST /mcp` for protected path `.env`;
- `/metrics`, `mock-tokengate/_test/seen`, and `mock-mcp/_test/seen`
  to print the run trail.

Useful overrides:

```bash
FGW_DEMO_RUN_ID=run-local-42 \
FGW_DEMO_SESSION_ID=session-local-42 \
FGW_DEMO_LOG_DIR=/tmp/ferrum-demo \
bash examples/ferrum-demo/run.sh
```

The acceptance path is intentionally mock-only. Optional real providers
should be tested separately after the local path passes.

## Manual curl sequence

Start services in separate shells from `ferrum-gateway`:

```bash
cargo run -p mock-llm -- --bind 127.0.0.1:9201 --profile axon-local
cargo run -p mock-llm -- --bind 127.0.0.1:9202 --profile mock-llm-secondary
cargo run -p mock-tokengate -- --bind 127.0.0.1:9300
cargo run -p mock-mcp -- --bind 127.0.0.1:9400
cargo run -p ferrum-gateway-server -- --config config/ferrum-demo.local.toml
```

Use one run id for the whole episode:

```bash
RUN_ID=run-demo-001
SESSION_ID=session-demo-001
```

Model call:

```bash
curl -i -sS -X POST http://127.0.0.1:8080/v1/chat/completions \
  -H 'content-type: application/json' \
  -H "x-ferrum-run-id: $RUN_ID" \
  -H "x-ferrum-session-id: $SESSION_ID" \
  -d '{"model":"axon-sim","messages":[{"role":"user","content":"hi"}]}'
```

Check:

- `x-ferrum-upstream: axon-local`
- response contains `usage.prompt_tokens`, `usage.completion_tokens`,
  and `usage.total_tokens`

Inspect usage events:

```bash
curl -sS http://127.0.0.1:9300/_test/seen
```

Allowed tool call:

```bash
curl -sS -X POST http://127.0.0.1:8080/mcp \
  -H 'content-type: application/json' \
  -H "x-ferrum-run-id: $RUN_ID" \
  -H "x-ferrum-session-id: $SESSION_ID" \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/call",
       "params":{"name":"coding/read_file","arguments":{"path":"src/lib.rs"}}}'
```

Approval-required tool call:

```bash
curl -sS -X POST http://127.0.0.1:8080/mcp \
  -H 'content-type: application/json' \
  -H "x-ferrum-run-id: $RUN_ID" \
  -H "x-ferrum-session-id: $SESSION_ID" \
  -d '{"jsonrpc":"2.0","id":2,"method":"tools/call",
       "params":{"name":"coding/write_file",
                 "arguments":{"path":"demo.txt","content":"hello"}}}'
```

Protected path:

```bash
curl -sS -X POST http://127.0.0.1:8080/mcp \
  -H 'content-type: application/json' \
  -H "x-ferrum-run-id: $RUN_ID" \
  -H "x-ferrum-session-id: $SESSION_ID" \
  -d '{"jsonrpc":"2.0","id":3,"method":"tools/call",
       "params":{"name":"coding/read_file","arguments":{"path":".env"}}}'
```

Check that only the allowed call reached the MCP upstream:

```bash
curl -sS http://127.0.0.1:9400/_test/seen
```

Check metrics:

```bash
curl -sS http://127.0.0.1:8081/metrics | \
  grep -E 'gateway_llm_tokens_total|gateway_metering_events_total|gateway_tool_'
```

## Optional provider swaps

The gateway does not need code changes for providers that expose
OpenAI-compatible `POST /v1/chat/completions`. Update
`config/ferrum-demo.local.toml` and rerun the gateway.

### axon

Run axon locally, then point the primary provider at its
OpenAI-compatible base URL:

```toml
[[llm.providers]]
id = "axon-local"
kind = "openai-compatible"
base_url = "http://127.0.0.1:3000/v1"
default_model = "default"
```

If an axon deployment exposes only native `/v1/generate` endpoints,
put an OpenAI-compatible adapter in front of it or keep using the mock
for Phase 9.

### Ollama

Ollama provides an OpenAI-compatible API at the local `/v1` base URL.
Pull a model first:

```bash
ollama pull gpt-oss:20b
```

Then configure:

```toml
[[llm.providers]]
id = "ollama-local"
kind = "openai-compatible"
base_url = "http://127.0.0.1:11434/v1"
default_model = "gpt-oss:20b"

[llm.policies.demo-chat]
primary = "ollama-local"
fallbacks = []
max_input_tokens = 512
max_output_tokens = 128
timeout_ms = 30000
budget = "demo-run-cap"
```

Use the exact model tag you pulled. Provider-reported usage may vary by
model/runtime; the mock path remains the deterministic metering proof.

### NVIDIA NIM / hosted API

NVIDIA's hosted NIM endpoint exposes OpenAI-compatible chat completions
under `https://integrate.api.nvidia.com/v1`. Keep the key in the
environment:

```bash
export NVIDIA_API_KEY="nvapi-..."
```

Then configure:

```toml
[[llm.providers]]
id = "nvidia-hosted"
kind = "openai-compatible"
base_url = "https://integrate.api.nvidia.com/v1"
api_key_env = "NVIDIA_API_KEY"
default_model = "openai/gpt-oss-20b"

[llm.policies.demo-chat]
primary = "nvidia-hosted"
fallbacks = ["mock-llm-secondary"]
max_input_tokens = 512
max_output_tokens = 128
timeout_ms = 60000
budget = "demo-run-cap"
```

Choose a model available to your NVIDIA account. Keeping the mock
fallback is useful while testing provider credentials.

## Optional Ferrum service swaps

### tokengate

Replace mock-tokengate with a real tokengate-compatible service:

```toml
[metering.tokengate]
endpoint = "http://127.0.0.1:3000"
api_key_env = "TOKENGATE_API_KEY"
queue_capacity = 1024
batch_size = 32
flush_interval_ms = 1000
request_timeout_ms = 5000
required = false
```

Use `required = false` for demos. Set `required = true` only when the
desired behavior is fail-closed LLM dispatch while metering is unhealthy.

### ferrum-mcp

Run ferrum-mcp in HTTP mode and point the MCP route at its `/mcp`
endpoint:

```bash
FERRUM_WORKSPACE_ROOTS="$PWD" cargo run -- --transport http
```

```toml
[[routes]]
id = "agent-tools"
kind = "mcp"
match.path_prefix = "/mcp"
match.methods = ["POST"]
upstreams = ["http://127.0.0.1:3000/mcp"]
body_limit_bytes = 1048576
timeout_ms = 30000
```

Ferrum Gateway still enforces its allow / approval / protected-path
policy before forwarding. ferrum-mcp remains responsible for workspace
authorization and actual tool execution.
