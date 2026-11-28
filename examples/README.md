# Examples

Copy-pasteable CLI recipes and MCP configurations for `funnel`.

All examples work either **zero-config** (auto-detecting `pi`, `claude`, `codex`, or `opencode` in `PATH`) or with an OpenAI-compatible endpoint (`FUNNEL_BASE_URL` + `FUNNEL_API_KEY` + `FUNNEL_MAP_MODEL`).

| Example | What it demonstrates |
|---|---|
| [`01-repo-audit.sh`](01-repo-audit.sh) | `funnel filter` and `funnel map-reduce` over `**/*.go` (respects `.gitignore`) |
| [`02-log-triage.sh`](02-log-triage.sh) | Splitting a large log file with `--chunks-from` into a single incident timeline |
| [`03-release-notes.sh`](03-release-notes.sh) | Piping `git log` over `stdin` into `funnel map-reduce` |
| [`04-mcp-configs.md`](04-mcp-configs.md) | `mcp.json` configs for local `stdio` (auto-detect), Ollama, and `--http` cluster mode |
