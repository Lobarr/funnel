#!/usr/bin/env bash
set -euo pipefail

# Pipe git commits over stdin into funnel map-reduce to generate release notes.
# Usage: ./03-release-notes.sh [commit-count]

COUNT="${1:-50}"

git log --oneline -n "$COUNT" | funnel map-reduce \
  --concurrency 8 \
  --map "Classify this commit (feat/fix/refactor/chore) and summarize in 1 line: {{item}}" \
  --reduce "Group into clean Markdown release notes under Features, Fixes, and Chores."
