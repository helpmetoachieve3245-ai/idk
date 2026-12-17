#!/usr/bin/env bash
set -euo pipefail

BASE="${OPENCODE_BASE_URL:-http://127.0.0.1:4096}"
PW="${OPENCODE_SERVER_PASSWORD:?OPENCODE_SERVER_PASSWORD not set}"
AUTH="opencode:${PW}"

hr() { printf '%.0s─' {1..60}; echo; }

hr; echo "server info"; hr
curl -s -u "$AUTH" "$BASE/api/info" | head -c 600; echo

hr; echo "plugins"; hr
opencode plugin list 2>/dev/null || echo "(plugin list failed)"

hr; echo "models (first 20)"; hr
curl -s -u "$AUTH" "$BASE/api/model" | head -c 1200; echo

hr; echo "active sessions"; hr
curl -s -u "$AUTH" "$BASE/api/session/active"; echo

hr; echo "server log (last 40 lines with errors)"; hr
grep -E "loading plugin|failed to load|error|limit|prompt" \
  /tmp/opencode-parasite.log 2>/dev/null | tail -40 || echo "(no log)"