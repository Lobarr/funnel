#!/usr/bin/env bash
set -euo pipefail

# Split a large crash/application log into 200-line chunks and synthesize one timeline.
# Usage: ./02-log-triage.sh /path/to/pod.log

LOG_FILE="${1:?usage: $0 <log-file>}"

funnel map-reduce \
  --chunks-from "$LOG_FILE" \
  --chunk-lines 200 \
  --concurrency 8 \
  --map "Extract errors, panics, timeouts, and timestamps from {{label}}. Reply 'clean' if none." \
  --reduce "Synthesize a single chronological root-cause timeline from these log chunks."
