#!/usr/bin/env bash
set -euo pipefail

INPUT_VIDEO="${1:-}"
API_URL="${API_URL:-http://localhost:8000}"
STORE_ID="${STORE_ID:-STORE_BLR_002}"
OUTPUT="${OUTPUT:-data/events.jsonl}"

ARGS=(-m pipeline.detect --store-id "$STORE_ID" --output "$OUTPUT" --api-url "$API_URL")
if [[ -n "$INPUT_VIDEO" ]]; then
  ARGS+=(--input "$INPUT_VIDEO")
fi

python "${ARGS[@]}"

