# F1 telemetry data app (ClickHouse + Metabase)

Loads Formula 1 data from [FastF1](https://docs.fastf1.dev/) (timing, telemetry, weather, race control),
[Jolpica](https://github.com/jolpica/jolpica-f1) (driver details, standings) and optionally
[OpenF1](https://openf1.org/) (team radio, live timing) into ClickHouse, for a Metabase data app.

## Requirements

- Python 3.10 or newer
- A ClickHouse service, e.g. ClickHouse Cloud (HTTPS, port 8443). For a local ClickHouse without TLS,
  set `CLICKHOUSE_SECURE=false` and `CLICKHOUSE_PORT=8123` in `.env`.
- Disk: telemetry is the bulk of the data, so full seasons with telemetry get large.
  FastF1 also caches downloads in `~/.fastf1_cache`.

## Install

```bash
git clone https://github.com/marcmetab/f1_telemetry_stream_DA.git
cd f1_telemetry_stream_DA
./install.sh
```

`install.sh` creates a Python virtual environment, installs the requirements, asks for your
credentials, saves them in `.env` and tests the ClickHouse connection.

### Credentials

Have your ClickHouse details ready before you run it. In ClickHouse Cloud, open your service, click
**Connect** and choose **HTTPS**. You can paste the URL it shows as the host.

| Setting | Required | What to enter |
|---|---|---|
| Host | Yes | Your ClickHouse host, e.g. `abc123.us-west-2.aws.clickhouse.cloud`, or `localhost` |
| HTTPS | Yes | Yes for ClickHouse Cloud (port 8443); no for a local ClickHouse without TLS (port 8123) |
| User, password | Yes | A ClickHouse user that can create databases and tables (Cloud: `default` and its password) |
| Database | Yes | Where the data goes; default `f1` |
| Formula 1 account | No | Lets FastF1 sign in to Formula 1 when it can't otherwise get timing data |
| OpenF1 account | No | Paid; only for real live data with `live_standings.py openf1` |

Passwords are typed hidden. Credentials are saved in `.env` in the repo folder, which is readable only
by you and ignored by git. To change them:

```bash
./install.sh --configure  # asks again; press Enter to keep a current value
./install.sh --check      # tests the connection only
```

You can also edit `.env` by hand; `.env.example` lists every setting. Without a terminal (e.g. in CI),
`install.sh` copies `.env.example` to `.env` for you to fill in.

## Load data

```bash
./load.sh quick           # one race: 2024 São Paulo GP, qualifying + race, with telemetry (~5-10 min)
./load.sh status          # what's loaded, row counts and sizes per table
```

`quick` is enough to try every tab of the app. When you want more:

| Command | Loads | Rough time |
|---|---|---|
| `./load.sh quick` | 2024 São Paulo GP, qualifying and race, with telemetry | ~5-10 min |
| `./load.sh season 2024` | A full season: qualifying, sprints and races, with telemetry | ~1-2 h |
| `./load.sh season 2024 --no-telemetry` | Same, without car and position telemetry | much faster |
| `./load.sh full` | 2018 to today, every session, plus team radio | many hours |

Each load also builds the driver table and creates the standings and mimic-stream tables and views,
so the app has everything it queries. To redo only that step: `./load.sh views`.

If sessions fail with "The data you are trying to access has not been loaded yet", FastF1 couldn't get
timing data from Formula 1. Add a Formula 1 account with `./install.sh --configure`, or try again later.

Loads resume. Sessions already loaded are skipped, so you can stop with Ctrl-C and run the same
command again. Failed sessions are retried on the next run; `./load.sh status` lists them.
Extra flags go to the loader, e.g. `./load.sh season 2023 --radio`.

## Live feed demo

Replay a loaded race into ClickHouse as if it were live, for the app's live views:

```bash
./load.sh stream                  # 2024 São Paulo GP race (session 2024215) at 5x speed
./load.sh stream 2024215 1        # real time
.venv/bin/python mimic_stream.py list   # other races with telemetry loaded
```

Live championship standings during a replay:

```bash
.venv/bin/python live_standings.py replay --session-id 2024215 --speed 30
```

## Connect Metabase

In Metabase, add a ClickHouse database with the same host, port, user and password as `.env`,
database `f1`, with SSL on if `CLICKHOUSE_SECURE` is true. The app queries the `v_*` views; see
`championship_tab_cursor_prompt.md` and `mimic_tab_cursor_prompt.md` for what each tab uses.

## Scripts

| Script | What it does |
|---|---|
| `f1_to_clickhouse.py` | Main loader (used by `load.sh`): sessions, results, laps, telemetry, weather, race control |
| `build_driver_table.py` | `f1.driver`: one row per driver per season |
| `live_standings.py` | Championship standings views, plus live standings (replay or OpenF1) |
| `mimic_stream.py` | Replays a race as a live telemetry stream |

All scripts read `CLICKHOUSE_HOST`, `CLICKHOUSE_PORT`, `CLICKHOUSE_USER`, `CLICKHOUSE_PASSWORD`,
`CLICKHOUSE_SECURE` (default `true`) and `CLICKHOUSE_DB` (default `f1`). `load.sh` reads them from `.env`; to run a script directly, export
them first: `set -a; . ./.env; set +a`.
