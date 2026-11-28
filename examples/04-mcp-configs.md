# MCP Configurations

## 1. Local `stdio` — Zero-Config (Auto-detects `pi`, `claude`, `codex`, or `opencode`)

```json
{
  "mcpServers": {
    "funnel": {
      "command": "funnel",
      "args": ["mcp"]
    }
  }
}
```

## 2. Local `stdio` — Explicit Agent & Model

```json
{
  "mcpServers": {
    "funnel": {
      "command": "funnel",
      "args": ["mcp", "--agent", "pi", "--map-model", "<your-model>"]
    }
  }
}
```

## 3. Local Air-Gapped Ollama

```json
{
  "mcpServers": {
    "funnel": {
      "command": "funnel",
      "args": ["mcp"],
      "env": {
        "FUNNEL_BASE_URL": "http://localhost:11434/v1",
        "FUNNEL_MAP_MODEL": "<your-ollama-model>"
      }
    }
  }
}
```

## 4. Cluster / Shared Hub (`Streamable HTTP` + OTel)

```bash
FUNNEL_BASE_URL="https://litellm.example.com/v1" \
FUNNEL_API_KEY="$LITELLM_API_KEY" \
FUNNEL_MAP_MODEL="<your-model>" \
OTEL_EXPORTER_OTLP_ENDPOINT="http://otel-collector:4318" \
funnel mcp --http :8080
```

Exposes:
- `/` — MCP Streamable HTTP
- `/metrics` — Prometheus/OTel metrics
- `/healthz` — health probe
- `/debug/pprof/` — Go runtime profiles
