# funnel

**Out-of-band Map-Reduce MCP & CLI for AI agents.**  
*Many inputs in, one synthesized output out — without blowing up your main agent's context window.*

---

## Why not just subagents?

| | **Subagents** | **`funnel`** |
|---|---|---|
| **Orchestration** | Parent LLM burns tokens & turns playing traffic cop | Deterministic Go worker pool (zero orchestration tokens) |
| **Context cost** | Every shard reply lands in the parent's context | Shards stay **out-of-band**; parent receives only the final synthesis |
| **File loading** | Agent must read 80 files into tool-call JSON first | Pass `glob: "**/*.go"` — `funnel` reads `.gitignore`-filtered files directly |
| **Large fan-outs** | Hits rate limits or overflows reducer context | Bounded concurrency, retries, and **automatic tree-reduction** |
| **Cost split** | Usually runs on the parent's expensive model | Run `map` on fast/cheap models (`<your-model>`), `reduce` on whatever you want |

---

## Install

```bash
go install github.com/Lobarr/funnel/cmd/funnel@latest
```

### Zero-config with an existing agent CLI
If you already have `pi`, `claude`, `codex`, or `opencode` installed and authenticated, `funnel` auto-detects it from `PATH` with **no extra API keys**:

```bash
funnel map-reduce --agent pi --model <your-model> --glob "**/*.go" ...
```

### Or via OpenAI-compatible HTTP endpoint
Works with OpenRouter, LiteLLM, OpenAI, vLLM, Ollama:

```bash
export FUNNEL_BASE_URL="https://openrouter.ai/api/v1" # or http://localhost:11434/v1
export FUNNEL_API_KEY="sk-..."
export FUNNEL_MAP_MODEL="<your-model>"
```

---

## MCP Setup

### Local (`stdio`) — Claude Code, Cursor, `pi`, OpenCode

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

Or pin an agent preset / model explicitly: `"args": ["mcp", "--agent", "pi", "--map-model", "<your-model>"]`.

### Cluster / Shared Hub (`Streamable HTTP`)

```bash
funnel mcp --http :8080
```

Exposes `/` (MCP Streamable HTTP), `/metrics` (OTel/Prometheus), `/healthz`, and `/debug/pprof/`, with trace-correlated `slog` JSON logs on `stderr` and optional OTLP/HTTP export via `OTEL_EXPORTER_OTLP_ENDPOINT`.

---

## Examples

See [`examples/`](examples/) for copy-pasteable recipes:
- [`01-repo-audit.sh`](examples/01-repo-audit.sh) — `filter` + `map-reduce` across `**/*.go`
- [`02-log-triage.sh`](examples/02-log-triage.sh) — `--chunks-from` crash-log timeline synthesis
- [`03-release-notes.sh`](examples/03-release-notes.sh) — `git log | funnel map-reduce` over `stdin`
- [`04-mcp-configs.md`](examples/04-mcp-configs.md) — `mcp.json` configs for `stdio`, Ollama, and `--http` cluster mode

---

## MCP Tools

| Tool | What it does |
|---|---|
| `funnel_map_reduce` | Fan out `map_prompt` across `items` / `paths` / `glob` / `chunks_from`, tree-reduce if needed, return only the final synthesis + stats |
| `funnel_filter` | Evaluate a yes/no `predicate_prompt` in parallel and return only matching items with 1-line reasons |
| `funnel_map` | Fan out `map_prompt` and return structured per-item outputs (supports `json_mode`) |
| `funnel_reduce` | Standalone synthesis over an array of inputs with automatic tree-reduction |

---

## CLI Usage

```bash
# Audit every Go file (respects .gitignore) and synthesize a ranked report
funnel map-reduce \
  --glob "**/*.go" \
  --map "List any security or concurrency bugs in {{label}}." \
  --reduce "Deduplicate and rank the top 5 fixes."

# Filter a codebase to only files touching auth
funnel filter \
  --glob "**/*.go" \
  --predicate "Does this file implement authentication or JWT verification?"

# Pipe lines from stdin
git log --oneline -n 50 | funnel map-reduce \
  --map "Categorize this commit: {{item}}" \
  --reduce "Write concise release notes grouped by category."
```

---

## Contributing

`funnel` is intentionally small, readable Go (`internal/shard`, `internal/llm`, `internal/engine`, `internal/server`, `cmd/funnel`).  
Run tests with:

```bash
go test -race ./...
```
