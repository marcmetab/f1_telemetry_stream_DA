#!/usr/bin/env bash
# install.sh - set up the Python environment, choose ClickHouse or PostgreSQL, save your credentials
#              and check the database connection.
#
#   ./install.sh              create .venv, install requirements, ask for credentials (first run), test the connection
#   ./install.sh --configure  ask for credentials again (current values are the defaults) and test the connection
#   ./install.sh --check      only test the connection
#
# Credentials are saved in .env (git-ignored, readable only by you). You can also edit it by hand;
# .env.example lists every setting.
set -euo pipefail
cd "$(dirname "$0")"

VENV=.venv
PY="$VENV/bin/python"
PLACEHOLDER_HOST="your-instance.region.aws.clickhouse.cloud"

say()  { printf '\033[1;34m==>\033[0m %s\n' "$*"; }
fail() { printf '\033[1;31mERROR:\033[0m %s\n' "$*" >&2; exit 1; }
interactive() { [ -t 0 ] && [ -t 1 ]; }

# ------------------------------------------------------------------ prompts

# ask VAR "Question" "default"
ask() {
  local reply
  read -r -p "  $2 [${3}]: " reply </dev/tty
  printf -v "$1" '%s' "${reply:-$3}"
}

# ask_secret VAR "Question" "current value" -> input hidden; Enter keeps the current value
ask_secret() {
  local reply hint=""
  [ -n "$3" ] && hint=" [Enter keeps the current one]"
  read -r -s -p "  $2$hint: " reply </dev/tty
  echo >/dev/tty
  printf -v "$1" '%s' "${reply:-$3}"
}

# ask_yes VAR "Question" y|n
ask_yes() {
  local reply def=$3 shown="y/N"
  [ "$def" = y ] && shown="Y/n"
  read -r -p "  $2 ($shown): " reply </dev/tty
  reply=$(printf '%s' "${reply:-$def}" | tr '[:upper:]' '[:lower:]')
  case "$reply" in y|yes) printf -v "$1" y ;; *) printf -v "$1" n ;; esac
}

# single-quote a value for .env, which bash sources
q() { printf "'%s'" "$(printf '%s' "$1" | sed "s/'/'\\\\''/g")"; }

configure() {
  interactive || fail "No terminal to ask for credentials. Copy .env.example to .env and edit it."

  # current values are the defaults
  if [ -f .env ]; then set -a; . ./.env; set +a; fi
  local dbtype=${DB_TYPE:-clickhouse}
  local f1_user=${F1_USERNAME:-} f1_pass=${F1_PASSWORD:-}
  local of1_user=${OPENF1_USERNAME:-} of1_pass=${OPENF1_PASSWORD:-}

  echo
  say "Database"
  echo "  1) ClickHouse  (ClickHouse Cloud or self-hosted; best for large telemetry loads)"
  echo "  2) PostgreSQL"
  local choice def=1
  [ "$dbtype" = postgres ] && def=2
  while :; do
    ask choice "Load the data into" "$def"
    case "$choice" in 1|clickhouse|ClickHouse) dbtype=clickhouse; break ;;
                      2|postgres|postgresql|PostgreSQL) dbtype=postgres; break ;; esac
    echo "  Enter 1 or 2."
  done

  local host port user password db secure sslmode schema
  if [ "$dbtype" = clickhouse ]; then
    host=${CLICKHOUSE_HOST:-} port=${CLICKHOUSE_PORT:-} user=${CLICKHOUSE_USER:-default}
    password=${CLICKHOUSE_PASSWORD:-} db=${CLICKHOUSE_DB:-f1} secure=${CLICKHOUSE_SECURE:-true}
    [ "$host" = "$PLACEHOLDER_HOST" ] && host=""
    echo
    say "ClickHouse connection"
    echo "  ClickHouse Cloud: open your service, click Connect, and choose HTTPS to see the host, user and password."
  else
    host=${PGHOST:-} port=${PGPORT:-} user=${PGUSER:-postgres}
    password=${PGPASSWORD:-} db=${PGDATABASE:-postgres} sslmode=${PGSSLMODE:-prefer} schema=${F1_SCHEMA:-f1}
    echo
    say "PostgreSQL connection"
    echo "  Use a user that can create a schema, tables and views in the database you pick."
  fi

  while :; do
    ask host "Host" "${host:-required}"
    [ "$host" != "required" ] && [ -n "$host" ] && break
    echo "  The host is required."
  done
  # accept a pasted URL (https://host:port/, postgresql://user:pass@host:port/db?sslmode=...):
  # keep the host, and take the port, user and database from it when given
  host=${host#*://}; host=${host%%\?*}
  if [[ "$host" == *@* ]]; then
    local creds=${host%@*}; host=${host##*@}
    [ "$dbtype" = postgres ] && user=${creds%%:*}
  fi
  if [[ "$host" == */* ]]; then
    local path=${host#*/}; host=${host%%/*}
    [ "$dbtype" = postgres ] && [ -n "$path" ] && db=${path%%/*}
  fi
  if [[ "$host" == *:* ]]; then port=${host##*:}; host=${host%%:*}; fi
  local is_local=n
  case "$host" in localhost|127.0.0.1|host.docker.internal) is_local=y ;; esac

  if [ "$dbtype" = clickhouse ]; then
    local tls_default=y
    [ "$is_local" = y ] && tls_default=n
    case "$(printf '%s' "$secure" | tr '[:upper:]' '[:lower:]')" in 0|false|no) tls_default=n ;; esac
    local tls; ask_yes tls "Connect over HTTPS (ClickHouse Cloud: yes)?" "$tls_default"
    if [ "$tls" = y ]; then secure=true; port=${port:-8443}; else secure=false; port=${port:-8123}; fi
    [ "$secure" = true ] && [ "$port" = 8123 ] && port=8443
    [ "$secure" = false ] && [ "$port" = 8443 ] && port=8123
    ask port "Port" "$port"
    ask user "User" "$user"
    ask_secret password "Password" "$password"
    ask db "Database to load into" "$db"
  else
    ask port "Port" "${port:-5432}"
    ask db "Database" "$db"
    ask user "User" "$user"
    ask_secret password "Password" "$password"
    [ "$is_local" = n ] && [ "$sslmode" = prefer ] && sslmode=require
    echo "  SSL: require for cloud databases (RDS, Cloud SQL, Azure, Supabase ...), disable for a local one."
    while :; do
      ask sslmode "SSL mode (disable / prefer / require / verify-full)" "$sslmode"
      case "$sslmode" in disable|allow|prefer|require|verify-ca|verify-full) break ;; esac
      echo "  Enter one of: disable, prefer, require, verify-full."
    done
    ask schema "Schema to load into (created if missing)" "$schema"
  fi

  echo
  say "Formula 1 account (optional)"
  echo "  FastF1 can sign in to Formula 1 to load timing data it otherwise sometimes can't get."
  local want; ask_yes want "Add a Formula 1 account?" "$([ -n "$f1_user" ] && echo y || echo n)"
  if [ "$want" = y ]; then
    ask f1_user "F1 account email" "${f1_user}"
    ask_secret f1_pass "F1 account password" "$f1_pass"
  else
    f1_user=""; f1_pass=""
  fi

  echo
  say "OpenF1 account (optional, paid: only for real live data with 'live_standings.py openf1')"
  ask_yes want "Add an OpenF1 account?" "$([ -n "$of1_user" ] && echo y || echo n)"
  if [ "$want" = y ]; then
    ask of1_user "OpenF1 username" "${of1_user}"
    ask_secret of1_pass "OpenF1 password" "$of1_pass"
  else
    of1_user=""; of1_pass=""
  fi

  umask 077
  {
    echo "# Written by ./install.sh --configure. Edit by hand or re-run it. Git-ignored; see .env.example."
    echo "DB_TYPE=$(q "$dbtype")"
    echo
    if [ "$dbtype" = clickhouse ]; then
      echo "CLICKHOUSE_HOST=$(q "$host")"
      echo "CLICKHOUSE_SECURE=$(q "$secure")"
      echo "CLICKHOUSE_PORT=$(q "$port")"
      echo "CLICKHOUSE_USER=$(q "$user")"
      echo "CLICKHOUSE_PASSWORD=$(q "$password")"
      echo "CLICKHOUSE_DB=$(q "$db")"
    else
      echo "PGHOST=$(q "$host")"
      echo "PGPORT=$(q "$port")"
      echo "PGDATABASE=$(q "$db")"
      echo "PGUSER=$(q "$user")"
      echo "PGPASSWORD=$(q "$password")"
      echo "PGSSLMODE=$(q "$sslmode")"
      echo "F1_SCHEMA=$(q "$schema")"
    fi
    echo
    echo "F1_USERNAME=$(q "$f1_user")"
    echo "F1_PASSWORD=$(q "$f1_pass")"
    echo
    echo "OPENF1_USERNAME=$(q "$of1_user")"
    echo "OPENF1_PASSWORD=$(q "$of1_pass")"
  } > .env
  chmod 600 .env
  echo
  say "Saved to .env"
}

# ------------------------------------------------------------------ connection test

check_connection() {
  [ -f .env ] || fail "No .env file. Run ./install.sh first."
  set -a; . ./.env; set +a
  if [ "${DB_TYPE:-clickhouse}" = postgres ]; then
    [ -n "${PGHOST:-}" ] || fail "No PostgreSQL host in .env. Run ./install.sh --configure"
    say "Testing connection to PostgreSQL ${PGHOST}:${PGPORT:-5432}/${PGDATABASE:-} as ${PGUSER:-}"
  else
    [ -n "${CLICKHOUSE_HOST:-}" ] && [ "${CLICKHOUSE_HOST}" != "$PLACEHOLDER_HOST" ] \
      || fail "No ClickHouse host in .env. Run ./install.sh --configure"
    say "Testing connection to ClickHouse ${CLICKHOUSE_HOST}:${CLICKHOUSE_PORT:-default port} as ${CLICKHOUSE_USER:-default}"
  fi
  "$PY" db.py check \
    || fail "Could not connect. Fix the details with ./install.sh --configure (or edit .env), then ./install.sh --check"
  say "Ready. Next: ./load.sh quick"
}

# ------------------------------------------------------------------ main

case "${1:-}" in
  --check)
    [ -x "$PY" ] || fail "No $VENV yet. Run ./install.sh first."
    check_connection; exit 0 ;;
  --configure)
    configure
    if [ -x "$PY" ]; then check_connection; else say "Next: ./install.sh"; fi
    exit 0 ;;
  "") ;;
  *) sed -n '2,10p' "$0" | sed 's/^# \{0,1\}//'; exit 1 ;;
esac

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

# 3. Credentials
if [ ! -f .env ]; then
  if interactive; then
    configure
  else
    cp .env.example .env
    chmod 600 .env
    say "Created .env from .env.example. Add your ClickHouse host and password to it"
    say "(or run ./install.sh --configure in a terminal), then run: ./install.sh --check"
    exit 0
  fi
fi

# 4. Connection test
check_connection
