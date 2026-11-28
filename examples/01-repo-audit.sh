#!/usr/bin/env bash
set -euo pipefail

# Sweep a Go codebase out-of-band without loading all files into an agent's context.
# Override model/agent via: FUNNEL_AGENT=pi FUNNEL_MAP_MODEL=<your-model> ./01-repo-audit.sh

echo "==> 1. Filter to files handling auth or secrets"
funnel filter \
  --glob "**/*.go" \
  --concurrency 8 \
  --predicate "Does this file handle authentication, tokens, cryptography, or file-path access?"

echo ""
echo "==> 2. Map-reduce security & concurrency review"
funnel map-reduce \
  --glob "**/*.go" \
  --concurrency 8 \
  --map "List any real bugs, race conditions, or security issues in {{label}} (max 3 bullets, or 'None')." \
  --reduce "Deduplicate and rank the top 5 actionable findings across all files."
