#!/usr/bin/env bash
set -euo pipefail

PORT="${OPENCODE_PORT:-4096}"
PASS_FILE="/tmp/myagent-server-password"

# ── 1. Determine password (env > persisted file > generate) ────────
if [[ -n "${OPENCODE_SERVER_PASSWORD:-}" ]]; then
  PASS="$OPENCODE_SERVER_PASSWORD"
elif [[ -f "$PASS_FILE" ]]; then
  PASS="$(cat "$PASS_FILE")"
else
  PASS="parasite-$(openssl rand -hex 8)"
  echo "$PASS" > "$PASS_FILE"
  chmod 600 "$PASS_FILE"
fi

export OPENCODE_SERVER_PASSWORD="$PASS"
echo "→ password: $PASS"
echo "→ port    : $PORT"

# ── 2. Is our server already responding with this password? ────────
if curl -sf -u "opencode:$PASS" "http://127.0.0.1:$PORT/api/model" >/dev/null 2>&1; then
  echo "✓ reusing running server on :$PORT"
else
  # Is SOMETHING on the port with a different password?
  CODE=$(curl -s -o /dev/null --max-time 2 -w '%{http_code}' \
    "http://127.0.0.1:$PORT/api/model" 2>/dev/null || echo "000")

  if [[ "$CODE" =~ ^[1-5][0-9][0-9]$ ]]; then
    echo "✗ port $PORT is held by a server with a different password (HTTP $CODE)"
    echo "  stopping it and starting fresh…"
    opencode service stop 2>/dev/null || true
    pkill -9 -f "opencode serve" 2>/dev/null || true
    sleep 2
  fi

  # ── 3. Start fresh ─────────────────────────────────────────────
  echo "→ starting server on :$PORT"
  nohup opencode serve --port "$PORT" > /tmp/myagent-server.log 2>&1 &

  for i in $(seq 1 30); do
    if curl -sf -u "opencode:$PASS" "http://127.0.0.1:$PORT/api/model" >/dev/null 2>&1; then
      echo "✓ server ready"
      break
    fi
    sleep 1
  done

  if ! curl -sf -u "opencode:$PASS" "http://127.0.0.1:$PORT/api/model" >/dev/null 2>&1; then
    echo "✗ server failed to start. Last 30 log lines:"
    tail -n 30 /tmp/myagent-server.log
    exit 1
  fi
fi

exec npx --yes tsx myagent.ts "$@"