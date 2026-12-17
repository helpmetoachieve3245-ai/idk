#!/usr/bin/env bash
set -euo pipefail

PORT="${OPENCODE_PORT:-4096}"
PASS="${OPENCODE_SERVER_PASSWORD:-demo-$(openssl rand -hex 8)}"
export OPENCODE_SERVER_PASSWORD="$PASS"
export OPENCODE_BASE_URL="http://127.0.0.1:${PORT}"

echo "→ Password: ${PASS}"

if ! curl -sf -u "opencode:${PASS}" "http://127.0.0.1:${PORT}/api/model" >/dev/null 2>&1; then
  echo "→ Starting server on :${PORT}…"
  nohup opencode serve --port "$PORT" > /tmp/opencode-demo.log 2>&1 &
  SERVER_PID=$!
  echo "  PID: ${SERVER_PID}"
  for _ in $(seq 1 30); do
    if curl -sf -u "opencode:${PASS}" "http://127.0.0.1:${PORT}/api/model" >/dev/null 2>&1; then
      echo "✓ Server ready"
      break
    fi
    sleep 1
  done
else
  echo "✓ Reusing server on :${PORT}"
fi

trap '[[ -n "${SERVER_PID:-}" ]] && kill "$SERVER_PID" 2>/dev/null || true' EXIT

npx tsx parasite-demo.ts "$@"