#!/usr/bin/env bash
# install.sh - set up the Python environment and check the ClickHouse connection.
#
#   ./install.sh            create .venv, install requirements, create .env, test the connection
#   ./install.sh --check    only test the connection (after editing .env)
set -euo pipefail
cd "$(dirname "$0")"

VENV=.venv
PY="$VENV/bin/python"

say()  { printf '\033[1;34m==>\033[0m %s\n' "$*"; }
fail() { printf '\033[1;31mERROR:\033[0m %s\n' "$*" >&2; exit 1; }

check_connection() {
  [ -f .env ] || fail "No .env file. Run ./install.sh first."
  set -a; . ./.env; set +a
  [ -n "${CLICKHOUSE_HOST:-}" ] && [ "${CLICKHOUSE_HOST}" != "your-instance.region.aws.clickhouse.cloud" ] \
    || fail "Set CLICKHOUSE_HOST in .env (and CLICKHOUSE_PASSWORD), then run ./install.sh --check"
  say "Testing connection to ${CLICKHOUSE_HOST}:${CLICKHOUSE_PORT:-default port} as ${CLICKHOUSE_USER:-default}"
  "$PY" - <<'EOF'
import os, sys, clickhouse_connect
try:
    c = clickhouse_connect.get_client(
        host=os.environ["CLICKHOUSE_HOST"], port=int(os.environ.get("CLICKHOUSE_PORT", 8443 if os.environ.get("CLICKHOUSE_SECURE", "true").lower() not in ("0", "false", "no") else 8123)),
        username=os.environ.get("CLICKHOUSE_USER", "default"),
        password=os.environ.get("CLICKHOUSE_PASSWORD", ""), secure=os.environ.get("CLICKHOUSE_SECURE", "true").lower() not in ("0", "false", "no"))
    print(f"    connected: ClickHouse {c.server_version}")
except Exception as e:
    sys.exit(f"    connection failed: {e}")
EOF
  say "Ready. Next: ./load.sh quick"
}

if [ "${1:-}" = "--check" ]; then
  [ -x "$PY" ] || fail "No $VENV yet. Run ./install.sh first."
  check_connection; exit 0
fi

# 1. Python 3.10 or newer
PYTHON=""
for cand in python3 python3.14 python3.13 python3.12 python3.11 python3.10; do
  if command -v "$cand" >/dev/null 2>&1 &&
     "$cand" -c 'import sys; sys.exit(0 if sys.version_info[:2] >= (3,10) else 1)' 2>/dev/null; then
    PYTHON=$cand; break
  fi
done
[ -n "$PYTHON" ] || fail "Python 3.10 or newer is required (e.g. 'brew install python')."
say "Using $($PYTHON --version) ($(command -v "$PYTHON"))"

# 2. Virtual environment + dependencies
if [ ! -x "$PY" ]; then
  say "Creating virtual environment in $VENV"
  "$PYTHON" -m venv "$VENV"
fi
say "Installing requirements (first run takes a few minutes)"
"$PY" -m pip install -q --upgrade pip
"$PY" -m pip install -q -r requirements.txt

# 3. Config
if [ ! -f .env ]; then
  cp .env.example .env
  say "Created .env from .env.example. Edit it with your ClickHouse host and password,"
  say "then run: ./install.sh --check"
  exit 0
fi

# 4. Connection test
check_connection
