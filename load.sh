#!/usr/bin/env bash
# load.sh - load F1 data into ClickHouse or PostgreSQL and set up everything the Metabase data app queries.
#
#   ./load.sh quick                    one race: 2024 Sao Paulo GP, qualifying + race, with telemetry
#   ./load.sh races 2024 Monaco Monza  qualifying + race for the races you name (any number)
#   ./load.sh season 2024              a full season: qualifying, sprints and races, with telemetry
#   ./load.sh season 2024 --no-telemetry   same, without car/position telemetry (much faster, smaller)
#   ./load.sh full                     2018 to today, every session, plus team radio
#   ./load.sh views                    (re)create driver table, standings views and mimic stream tables only
#   ./load.sh stream [SESSION_ID] [SPEED]   replay a loaded race as a live feed (default 2024215, 5x)
#   ./load.sh status                   what is loaded so far, and how big it is
#
# Every load first shows what it will load and an estimate of its size, then asks before loading.
#   --estimate   only show the estimate          -y, --yes   load without asking
# Loads resume: sessions already loaded are skipped, so you can stop with Ctrl-C and run again.
# Other flags after the preset go to the loader, e.g. ./load.sh season 2023 --radio
set -euo pipefail
cd "$(dirname "$0")"

PY=.venv/bin/python
LOADER=f1_to_clickhouse.py

say()  { printf '\033[1;34m==>\033[0m %s\n' "$*"; }
fail() { printf '\033[1;31mERROR:\033[0m %s\n' "$*" >&2; exit 1; }

[ -x "$PY" ] || fail "Run ./install.sh first."
[ -f .env ]  || fail "No .env file. Run ./install.sh first."
set -a; . ./.env; set +a
if [ "${DB_TYPE:-clickhouse}" = postgres ]; then
  [ -n "${PGHOST:-}" ] || fail "No PostgreSQL host in .env. Run ./install.sh --configure"
  DB_NAME="PostgreSQL"
else
  [ -n "${CLICKHOUSE_HOST:-}" ] || fail "No ClickHouse host in .env. Run ./install.sh --configure"
  DB_NAME="ClickHouse"
fi

# split our own flags from the ones passed to the loader
YES=n; ESTIMATE_ONLY=n; ARGS=()
for a in "$@"; do
  case "$a" in
    -y|--yes)   YES=y ;;
    --estimate) ESTIMATE_ONLY=y ;;
    *)          ARGS+=("$a") ;;
  esac
done
set -- ${ARGS[@]+"${ARGS[@]}"}

setup_app_objects() {
  local seasons
  seasons=$("$PY" db.py seasons)
  [ -n "$seasons" ] || fail "No races loaded yet. Run ./load.sh quick (or season YEAR) first."
  for y in $seasons; do
    say "Building driver table for $y"
    "$PY" build_driver_table.py --season "$y"
  done
  say "Creating championship standings tables and views"
  "$PY" live_standings.py setup
  say "Creating mimic stream tables and views"
  "$PY" mimic_stream.py setup
}

# load "what" loader-args... : show the estimate, ask, load, then set up the app objects
load() {
  local what=$1; shift
  say "Checking what $what would load into $DB_NAME ..."
  local est
  est=$("$PY" "$LOADER" "$@" --estimate 2>&1) || { echo "$est"; fail "Could not plan the load."; }
  echo "$est" | grep -v -E ' (INFO|WARNING) |^(req|core|_api|logger|transport|tokens|events) |Warning|warnings.warn'
  if echo "$est" | grep -q "Nothing to load"; then
    [ "$ESTIMATE_ONLY" = y ] && return
    say "Making sure the app's tables and views are up to date"
    setup_app_objects
    return
  fi
  [ "$ESTIMATE_ONLY" = y ] && return
  if [ "$YES" != y ]; then
    if [ -t 0 ]; then
      local reply
      read -r -p "Load this now? (y/N): " reply
      case "$(printf '%s' "$reply" | tr '[:upper:]' '[:lower:]')" in y|yes) ;; *) say "Nothing loaded."; exit 0 ;; esac
    else
      fail "Not a terminal, so can't ask. Re-run with --yes to load the above."
    fi
  fi
  say "Loading $what"
  "$PY" "$LOADER" "$@"
  setup_app_objects
}

cmd=${1:-}; shift || true
case "$cmd" in
  quick)
    load "the 2024 Sao Paulo GP (qualifying + race, with telemetry)" \
      --years 2024 --events Paulo --sessions Q R "$@"
    [ "$ESTIMATE_ONLY" = y ] || say "Done. Try the live feed with: ./load.sh stream 2024215"
    ;;
  races)
    year=${1:-}; [ -n "$year" ] && [ $# -ge 2 ] || fail "Usage: ./load.sh races YEAR EVENT [EVENT ...]   e.g. ./load.sh races 2024 Monaco Monza"
    shift
    events=(); extra=()
    for a in "$@"; do if [[ "$a" == -* ]] || [ ${#extra[@]} -gt 0 ]; then extra+=("$a"); else events+=("$a"); fi; done
    load "qualifying + race for ${events[*]} $year" \
      --years "$year" --events "${events[@]}" --sessions Q R ${extra[@]+"${extra[@]}"}
    ;;
  season)
    year=${1:-}; [ -n "$year" ] || fail "Usage: ./load.sh season YEAR [loader flags]"; shift
    load "the $year season (qualifying, sprint qualifying, sprints and races)" \
      --years "$year" --sessions Q SQ SS S R "$@"
    ;;
  full)
    load "2018 to today (every session, with team radio)" --years "2018-$(date +%Y)" --radio "$@"
    ;;
  views)
    setup_app_objects
    ;;
  stream)
    sid=${1:-2024215}; speed=${2:-5}
    say "Streaming session $sid at ${speed}x into the mimic tables (Ctrl-C to stop)"
    "$PY" mimic_stream.py stream --session-id "$sid" --speed "$speed"
    ;;
  status)
    "$PY" db.py status
    ;;
  *)
    sed -n '2,17p' "$0" | sed 's/^# \{0,1\}//'
    exit 1
    ;;
esac
