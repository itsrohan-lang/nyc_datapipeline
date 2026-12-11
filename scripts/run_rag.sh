#!/usr/bin/env bash
# Run the NYC Taxi Gold Hybrid RAG CLI (uses .venv if present).
# Usage:
#   scripts/run_rag.sh ingest
#   scripts/run_rag.sh query "What were the top 5 pickup zones in 2024?"
#   scripts/run_rag.sh chat
set -euo pipefail
cd "$(dirname "$0")/.."

PY_BIN="python3"
if [ -x ".venv/bin/python" ]; then
  PY_BIN=".venv/bin/python"
fi

if [ -f ".env" ]; then
  set -a
  # shellcheck disable=SC1091
  . ./.env
  set +a
fi

exec "$PY_BIN" -m rag.cli "$@"
