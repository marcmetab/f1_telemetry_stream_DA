#!/usr/bin/env bash
# load.sh - load F1 data into ClickHouse and set up everything the Metabase data app queries.
#
#   ./load.sh quick              one race (2024 Sao Paulo GP, qualifying + race, with telemetry)  ~5-10 min
#   ./load.sh season 2024        one full season: qualifying, sprints and races, with telemetry    ~1-2 h
#   ./load.sh season 2024 --no-telemetry   same, without car/position telemetry (much faster, smaller)
#   ./load.sh full               2018 to today, every session, plus team radio                     many hours
#   ./load.sh views              (re)create driver table, standings views and mimic stream tables only
#   ./load.sh stream [SESSION_ID] [SPEED]   replay a loaded race as a live feed (default 2024215, 5x)
#   ./load.sh status             what is loaded so far
#
# Loads resume: sessions already loaded are skipped, so you can stop with Ctrl-C and run again.
# Extra flags after the preset are passed to the loader, e.g. ./load.sh season 2023 --radio
set -euo pipefail
cd "$(dirname "$0")"

PY=.venv/bin/python
LOADER=f1_to_clickhouse.py

say()  { printf '\033[1;34m==>\033[0m %s\n' "$*"; }
fail() { printf '\033[1;31mERROR:\033[0m %s\n' "$*" >&2; exit 1; }

[ -x "$PY" ] || fail "Run ./install.sh first."
[ -f .env ]  || fail "No .env file. Run ./install.sh first."
set -a; . ./.env; set +a
[ -n "${CLICKHOUSE_HOST:-}" ] || fail "Set CLICKHOUSE_HOST in .env"

# Seasons that have finished races, for the driver table and standings
seasons_loaded() {
  "$PY" - <<'EOF'
import os, clickhouse_connect
c = clickhouse_connect.get_client(host=os.environ["CLICKHOUSE_HOST"], port=int(os.environ.get("CLICKHOUSE_PORT", 8443 if os.environ.get("CLICKHOUSE_SECURE", "true").lower() not in ("0", "false", "no") else 8123)),
    username=os.environ.get("CLICKHOUSE_USER", "default"), password=os.environ.get("CLICKHOUSE_PASSWORD", ""), secure=os.environ.get("CLICKHOUSE_SECURE", "true").lower() not in ("0", "false", "no"))
db = os.environ.get("CLICKHOUSE_DB", "f1")
print(" ".join(str(r[0]) for r in c.query(
    f"SELECT DISTINCT year FROM {db}.sessions FINAL WHERE session_name = 'Race' ORDER BY year").result_rows))
EOF
}

setup_app_objects() {
  local seasons
  seasons=$(seasons_loaded)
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

status() {
  "$PY" - <<'EOF'
import os, clickhouse_connect
c = clickhouse_connect.get_client(host=os.environ["CLICKHOUSE_HOST"], port=int(os.environ.get("CLICKHOUSE_PORT", 8443 if os.environ.get("CLICKHOUSE_SECURE", "true").lower() not in ("0", "false", "no") else 8123)),
    username=os.environ.get("CLICKHOUSE_USER", "default"), password=os.environ.get("CLICKHOUSE_PASSWORD", ""), secure=os.environ.get("CLICKHOUSE_SECURE", "true").lower() not in ("0", "false", "no"))
db = os.environ.get("CLICKHOUSE_DB", "f1")
print("Sessions by load status:")
for s, n in c.query(f"SELECT status, count() FROM {db}.load_log FINAL GROUP BY status ORDER BY status").result_rows:
    print(f"  {s:<10} {n}")
print("\nTables:")
for t, rows, size in c.query(f"""SELECT table, sum(rows), formatReadableSize(sum(bytes_on_disk))
    FROM system.parts WHERE database = '{db}' AND active GROUP BY table ORDER BY sum(rows) DESC""").result_rows:
    print(f"  {t:<28} {rows:>14,} rows  {size}")
failed = c.query(f"SELECT session_id, detail FROM {db}.load_log FINAL WHERE status = 'failed' LIMIT 10").result_rows
if failed:
    print("\nFailed sessions (re-run the same load to retry):")
    for sid, d in failed:
        print(f"  {sid}  {d[:120]}")
EOF
}

cmd=${1:-}; shift || true
case "$cmd" in
  quick)
    say "Loading 2024 Sao Paulo GP: qualifying + race, with telemetry"
    "$PY" "$LOADER" --years 2024 --events Paulo --sessions Q R "$@"
    setup_app_objects
    say "Done. Try the live feed with: ./load.sh stream 2024215"
    ;;
  season)
    year=${1:-}; [ -n "$year" ] || fail "Usage: ./load.sh season YEAR [loader flags]"; shift
    say "Loading $year season: qualifying, sprint qualifying, sprints and races"
    "$PY" "$LOADER" --years "$year" --sessions Q SQ SS S R "$@"
    setup_app_objects
    ;;
  full)
    say "Loading 2018 to today, every session, with team radio. This takes many hours"
    say "and tens of GB in ClickHouse. Ctrl-C to stop; re-run to resume."
    "$PY" "$LOADER" --years "2018-$(date +%Y)" --radio "$@"
    setup_app_objects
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
    status
    ;;
  *)
    sed -n '2,13p' "$0" | sed 's/^# \{0,1\}//'
    exit 1
    ;;
esac
