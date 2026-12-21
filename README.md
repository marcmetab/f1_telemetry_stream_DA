# F1 telemetry data app (ClickHouse or PostgreSQL + Metabase)

Loads Formula 1 data from [FastF1](https://docs.fastf1.dev/) (timing, telemetry, weather, race control),
[Jolpica](https://github.com/jolpica/jolpica-f1) (driver details, standings) and optionally
[OpenF1](https://openf1.org/) (team radio, live timing) into ClickHouse or PostgreSQL, for a Metabase
data app.

## Requirements

- Python 3.10 or newer
- One of:
  - **ClickHouse**, e.g. ClickHouse Cloud. Best for telemetry: a race takes about 35 MB.
  - **PostgreSQL** 13 or newer. The same race takes about 275 MB, so load the races you need or use
    `--no-telemetry` for whole seasons. Dashboards over raw telemetry are slower than on ClickHouse.
- Disk for FastF1's download cache in `~/.fastf1_cache` (about 100 MB per session with telemetry).

## Install

```bash
git clone https://github.com/marcmetab/f1_telemetry_stream_DA.git
cd f1_telemetry_stream_DA
./install.sh
```

`install.sh` creates a Python virtual environment, installs the requirements, asks which database to
load into and for its credentials, saves them in `.env`, and tests the connection.

### Credentials

Have your database details ready before you run it.

**ClickHouse.** In ClickHouse Cloud, open your service, click **Connect** and choose **HTTPS**. You
can paste the URL it shows as the host.

| Setting | What to enter |
|---|---|
| Host | e.g. `abc123.us-west-2.aws.clickhouse.cloud`, or `localhost` |
| HTTPS | Yes for ClickHouse Cloud (port 8443); no for a local ClickHouse without TLS (port 8123) |
| User, password | A user that can create databases and tables (Cloud: `default` and its password) |
| Database | Where the data goes; default `f1` |

**PostgreSQL.**

| Setting | What to enter |
|---|---|
| Host, port | e.g. `mydb.abc123.eu-west-1.rds.amazonaws.com`, port 5432 |
| Database | An existing database, e.g. `postgres` or `analytics` |
| User, password | A user that can create a schema, tables and views in that database |
| SSL mode | `require` for cloud databases (RDS, Cloud SQL, Azure, Supabase ...); `disable` for a local one |
| Schema | Where the data goes inside the database; default `f1`, created if missing |

**Both, optional.**

| Setting | What it's for |
|---|---|
| Formula 1 account | Lets FastF1 sign in to Formula 1 when it can't otherwise get timing data |
| OpenF1 account | Paid; only for real live data with `live_standings.py openf1` |

Passwords are typed hidden. Credentials are saved in `.env` in the repo folder, which is readable only
by you and ignored by git. To change them, or to switch database:

```bash
./install.sh --configure  # asks again; press Enter to keep a current value
./install.sh --check      # tests the connection only
```

You can also edit `.env` by hand; `.env.example` lists every setting. Without a terminal (e.g. in CI),
`install.sh` copies `.env.example` to `.env` for you to fill in.

## Load data

```bash
./load.sh quick           # one race: 2024 São Paulo GP, qualifying + race, with telemetry
./load.sh status          # what's loaded, row counts and sizes per table
```

Every load first shows what it will load and how big it is, then asks before loading:

```
2 session(s) to load into PostgreSQL (f1):

  2024 R21 São Paulo Grand Prix           Qualifying         ~ 1.11M rows
  2024 R21 São Paulo Grand Prix           Race               ~ 1.84M rows

  Total:     ~3.0M rows, ~430 MB in the database
  Download:  ~200 MB into the FastF1 cache (~/.fastf1_cache)
  Time:      ~2 min, more if Formula 1's servers are slow

Load this now? (y/N):
```

Sizes start from typical values and use the averages of what you've already loaded once there is
some data. Add `--estimate` to only see the estimate, or `--yes` to load without being asked
(needed when there's no terminal, e.g. in a scheduled job).

| Command | Loads |
|---|---|
| `./load.sh quick` | 2024 São Paulo GP, qualifying and race, with telemetry |
| `./load.sh races 2024 Monaco Monza` | Qualifying and race for the races you name, any number |
| `./load.sh season 2024` | A full season: qualifying, sprints and races, with telemetry |
| `./load.sh season 2024 --no-telemetry` | Same, without car and position telemetry: much smaller |
| `./load.sh full` | 2018 to today, every session, plus team radio |

Race names match the event, location or country, e.g. `Monaco`, `Monza`, `Silverstone`, `Japan`.

Each load also builds the driver table and creates the standings and mimic-stream tables and views,
so the app has everything it queries. To redo only that step: `./load.sh views`.

If sessions fail with "The data you are trying to access has not been loaded yet", FastF1 couldn't get
timing data from Formula 1. Add a Formula 1 account with `./install.sh --configure`, or try again later.

Loads resume. Sessions already loaded are skipped, so you can stop with Ctrl-C and run the same
command again. Failed sessions are retried on the next run; `./load.sh status` lists them.
Extra flags go to the loader, e.g. `./load.sh season 2023 --radio`.

## Live feed demo

Replay a loaded race into the database as if it were live, for the app's live views:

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

In Metabase, add a database with the same details as `.env`:

- **ClickHouse:** host, port, user and password, database `f1`, SSL on if `CLICKHOUSE_SECURE` is true.
- **PostgreSQL:** host, port, database, user and password, SSL as in `PGSSLMODE`. The tables and views
  are in the `f1` schema.

The app queries the `v_*` views, which have the same names and columns in both databases; see
`championship_tab_cursor_prompt.md` and `mimic_tab_cursor_prompt.md` for what each tab uses.
Questions written in the query builder on those views work on either database; native SQL questions
written in ClickHouse SQL need rewriting for PostgreSQL.

## Scripts

| Script | What it does |
|---|---|
| `f1_to_clickhouse.py` | Main loader (used by `load.sh`), for ClickHouse or PostgreSQL: sessions, results, laps, telemetry, weather, race control. `--estimate` shows the size only |
| `build_driver_table.py` | `f1.driver`: one row per driver per season |
| `live_standings.py` | Championship standings views, plus live standings (replay or OpenF1) |
| `mimic_stream.py` | Replays a race as a live telemetry stream |
| `db.py` | The connection layer for both databases, plus `check`, `seasons` and `status` commands |

`DB_TYPE` in `.env` (`clickhouse` or `postgres`) picks the database. ClickHouse uses `CLICKHOUSE_HOST`,
`CLICKHOUSE_PORT`, `CLICKHOUSE_USER`, `CLICKHOUSE_PASSWORD`, `CLICKHOUSE_SECURE` and `CLICKHOUSE_DB`;
PostgreSQL uses the standard `PGHOST`, `PGPORT`, `PGDATABASE`, `PGUSER`, `PGPASSWORD` and `PGSSLMODE`,
plus `F1_SCHEMA`. `load.sh` reads them from `.env`; to run a script directly, export them first:
`set -a; . ./.env; set +a`.

On PostgreSQL the table definitions are translated from the ClickHouse ones in the scripts, so there is
one schema to maintain; the views are written for each database.
