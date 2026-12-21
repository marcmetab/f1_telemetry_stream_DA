#!/usr/bin/env python3
"""
mimic_stream.py - Mimic a live telemetry stream into ClickHouse for the Metabase data app.

Replays a race that f1_to_clickhouse.py already loaded (car_telemetry + position_data + laps),
re-timestamped to "now" and inserted in small batches every tick, so ClickHouse and the app see
it exactly like a live feed (~4 Hz per car, 20 cars).

  f1.car_telemetry + f1.position_data + f1.laps  ──►  mimic_stream.py  ──►  f1.mimic_telemetry
                                                                              │ (materialized view)
                                                                              ▼
                                                                         f1.mimic_latest
                                                                              │
                                                     Metabase data app polls the v_mimic_* views

Creates in ClickHouse or PostgreSQL (database / schema f1, see db.py):
  Tables
    mimic_session        the session being streamed: status, progress, speed (latest row wins)
    mimic_telemetry      every streamed sample (append-only, 1-day TTL)
    mimic_latest         latest sample per driver, kept up to date by mimic_latest_mv
                         (PostgreSQL: upserted by this script with every batch)
  Views (what the app polls)
    v_mimic_status       one row: session, status, lap, progress, seconds since last data
    v_mimic_leaderboard  one row per driver: position, lap, speed, gear, drs, x/y, team colour
    v_mimic_recent       the last 2 minutes of samples per driver (speed traces, sparklines)
    v_mimic_throughput   rows ingested per second over the last 5 minutes (stream health)

Modes
  python mimic_stream.py setup                                    # create tables + views only
  python mimic_stream.py list                                     # races with telemetry loaded
  python mimic_stream.py stream --session-id 2024215              # real time (1x)
  python mimic_stream.py stream --session-id 2024215 --speed 5    # 5x, handy while building
  python mimic_stream.py stream --session-id 2024215 --from-lap 60 --loop
  python mimic_stream.py clear                                    # empty the mimic tables

Env:  DB_TYPE and the connection settings in db.py (./install.sh writes them to .env)
Deps: pip install -r requirements.txt
"""
from __future__ import annotations

import argparse
import datetime as dt
import logging
import os
import sys
import time

import pandas as pd

from db import DB, FINAL, KIND, connect

log = logging.getLogger("mimic")

FETCH_WINDOW_MS = 60_000       # how much source data (session time) to pull from the database at once
STATUS_EVERY_S = 5             # how often mimic_session gets a progress update
ASYNC = {"async_insert": 1, "wait_for_async_insert": 0}

# --------------------------------------------------------------------------- schema

SAMPLE_COLS = """
        driver_number UInt16,
        session_time_ms Int64,                     -- original session time of the sample
        lap UInt16,                                -- lap the car is currently on
        position UInt8,                            -- race position after last completed lap (grid before lap 1)
        speed Float32, rpm Float32, gear UInt8, throttle Float32, brake UInt8, drs UInt8,
        x Float32, y Float32, z Float32            -- 1/10 metre units, same as f1.position_data
"""

TABLES = [
    f"""CREATE TABLE IF NOT EXISTS {DB}.mimic_session (
        session_key String,
        session_id UInt32,
        year UInt16,
        event_name String,
        session_name LowCardinality(String),
        speed Float32,
        status LowCardinality(String),              -- streaming | finished | stopped
        current_lap UInt16 DEFAULT 0,
        total_laps UInt16 DEFAULT 0,
        progress Float32 DEFAULT 0,                 -- 0..1 through the replayed window
        rows_sent UInt64 DEFAULT 0,
        started_at DateTime64(3,'UTC'),
        updated_at DateTime64(3,'UTC')
    ) ENGINE = ReplacingMergeTree(updated_at) ORDER BY session_key""",

    f"""CREATE TABLE IF NOT EXISTS {DB}.mimic_telemetry (
        ingest_ts DateTime64(3,'UTC') DEFAULT now64(3),
        event_ts DateTime64(3,'UTC'),               -- re-timestamped to wall-clock "now"
        session_key String,
        session_id UInt32,{SAMPLE_COLS}
    ) ENGINE = MergeTree
      ORDER BY (session_key, driver_number, event_ts)
      TTL toDateTime(ingest_ts) + INTERVAL 1 DAY""",

    f"""CREATE TABLE IF NOT EXISTS {DB}.mimic_latest (
        event_ts DateTime64(3,'UTC'),
        session_key String,
        session_id UInt32,{SAMPLE_COLS}
    ) ENGINE = ReplacingMergeTree(event_ts) ORDER BY (session_key, driver_number)""",

    f"""CREATE MATERIALIZED VIEW IF NOT EXISTS {DB}.mimic_latest_mv TO {DB}.mimic_latest AS
    SELECT event_ts, session_key, session_id, driver_number, session_time_ms, lap, position,
           speed, rpm, gear, throttle, brake, drs, x, y, z
    FROM {DB}.mimic_telemetry""",
]

CURRENT = f"(SELECT session_key FROM {DB}.mimic_session {FINAL} ORDER BY started_at DESC LIMIT 1)"

VIEWS = [
    f"""CREATE OR REPLACE VIEW {DB}.v_mimic_status AS
    SELECT s.session_key AS session_key, session_id, year, event_name, session_name, speed, status,
           current_lap, total_laps, round(progress, 3) AS progress, rows_sent, started_at, updated_at,
           d.last_data_ts AS last_data_ts,
           dateDiff('millisecond', d.last_data_ts, now64(3)) / 1000 AS seconds_since_data
    FROM (SELECT * FROM {DB}.mimic_session FINAL ORDER BY started_at DESC LIMIT 1) AS s
    LEFT JOIN (SELECT session_key, max(ingest_ts) AS last_data_ts FROM {DB}.mimic_telemetry
               GROUP BY session_key) AS d ON d.session_key = s.session_key""",

    f"""CREATE OR REPLACE VIEW {DB}.v_mimic_leaderboard AS
    SELECT if(l.position = 0, 99, l.position) AS position,
           l.driver_number AS driver_number,
           r.abbreviation AS driver, r.full_name AS driver_full,
           ifNull(r.team_name, '') AS team,
           multiIf(ifNull(r.team_color, '') = '', '#888888', startsWith(r.team_color, '#'), r.team_color,
                   concat('#', r.team_color)) AS team_color,
           l.lap AS lap, l.speed AS speed, l.gear AS gear, l.rpm AS rpm, l.throttle AS throttle,
           l.brake AS brake, l.drs >= 10 AS drs_open, l.x AS x, l.y AS y,
           l.event_ts AS last_update,
           dateDiff('millisecond', l.event_ts, now64(3)) / 1000 AS seconds_since_update,
           l.session_key AS session_key
    FROM (SELECT * FROM {DB}.mimic_latest FINAL WHERE session_key = {CURRENT}) AS l
    LEFT JOIN (SELECT * FROM {DB}.results FINAL) AS r
           ON r.session_id = l.session_id AND r.driver_number = l.driver_number
    ORDER BY position, driver""",

    f"""CREATE OR REPLACE VIEW {DB}.v_mimic_recent AS
    SELECT t.event_ts AS event_ts, t.driver_number AS driver_number, r.abbreviation AS driver,
           multiIf(ifNull(r.team_color, '') = '', '#888888', startsWith(r.team_color, '#'), r.team_color,
                   concat('#', r.team_color)) AS team_color,
           t.lap AS lap, t.position AS position, t.speed AS speed, t.gear AS gear,
           t.throttle AS throttle, t.brake AS brake, t.x AS x, t.y AS y
    FROM {DB}.mimic_telemetry AS t
    LEFT JOIN (SELECT * FROM {DB}.results FINAL) AS r
           ON r.session_id = t.session_id AND r.driver_number = t.driver_number
    WHERE t.session_key = {CURRENT} AND t.event_ts > now64(3) - INTERVAL 2 MINUTE
    ORDER BY t.driver_number, t.event_ts""",

    f"""CREATE OR REPLACE VIEW {DB}.v_mimic_throughput AS
    SELECT toStartOfSecond(ingest_ts) AS second, count() AS rows
    FROM {DB}.mimic_telemetry
    WHERE ingest_ts > now64(3) - INTERVAL 5 MINUTE
    GROUP BY second ORDER BY second""",
]

# PostgreSQL versions of VIEWS: same names and columns. mimic_latest is a table upserted by the streamer
# (no materialized view), and old samples are removed by `clear` at the start of every stream (no TTL).
PG_COLOR = ("CASE WHEN coalesce(r.team_color, '') = '' THEN '#888888' WHEN r.team_color LIKE '#%' "
            "THEN r.team_color ELSE '#' || r.team_color END")

PG_EXTRA = [   # indexes for the views' polling queries
    f"CREATE INDEX IF NOT EXISTS mimic_telemetry_ingest_idx ON {DB}.mimic_telemetry (ingest_ts)",
    f"CREATE INDEX IF NOT EXISTS mimic_telemetry_recent_idx ON {DB}.mimic_telemetry (session_key, event_ts)",
]

PG_VIEWS = [
    f"""CREATE OR REPLACE VIEW {DB}.v_mimic_status AS
    SELECT s.session_key AS session_key, s.session_id, s.year, s.event_name, s.session_name, s.speed, s.status,
           s.current_lap, s.total_laps, round(s.progress::numeric, 3) AS progress, s.rows_sent,
           s.started_at, s.updated_at,
           d.last_data_ts AS last_data_ts,
           extract(epoch FROM now() - d.last_data_ts)::float8 AS seconds_since_data
    FROM (SELECT * FROM {DB}.mimic_session ORDER BY started_at DESC LIMIT 1) AS s
    LEFT JOIN LATERAL (SELECT max(ingest_ts) AS last_data_ts FROM {DB}.mimic_telemetry AS t
                       WHERE t.ingest_ts > now() - INTERVAL '1 day') AS d ON true""",

    f"""CREATE OR REPLACE VIEW {DB}.v_mimic_leaderboard AS
    SELECT CASE WHEN l.position = 0 THEN 99 ELSE l.position END AS position,
           l.driver_number AS driver_number,
           r.abbreviation AS driver, r.full_name AS driver_full,
           coalesce(r.team_name, '') AS team,
           {PG_COLOR} AS team_color,
           l.lap AS lap, l.speed AS speed, l.gear AS gear, l.rpm AS rpm, l.throttle AS throttle,
           l.brake AS brake, l.drs >= 10 AS drs_open, l.x AS x, l.y AS y,
           l.event_ts AS last_update,
           extract(epoch FROM now() - l.event_ts)::float8 AS seconds_since_update,
           l.session_key AS session_key
    FROM (SELECT * FROM {DB}.mimic_latest WHERE session_key = {CURRENT}) AS l
    LEFT JOIN {DB}.results AS r
           ON r.session_id = l.session_id AND r.driver_number = l.driver_number
    ORDER BY 1, 3""",

    f"""CREATE OR REPLACE VIEW {DB}.v_mimic_recent AS
    SELECT t.event_ts AS event_ts, t.driver_number AS driver_number, r.abbreviation AS driver,
           {PG_COLOR} AS team_color,
           t.lap AS lap, t.position AS position, t.speed AS speed, t.gear AS gear,
           t.throttle AS throttle, t.brake AS brake, t.x AS x, t.y AS y
    FROM {DB}.mimic_telemetry AS t
    LEFT JOIN {DB}.results AS r
           ON r.session_id = t.session_id AND r.driver_number = t.driver_number
    WHERE t.session_key = {CURRENT} AND t.event_ts > now() - INTERVAL '2 minutes'
    ORDER BY t.driver_number, t.event_ts""",

    f"""CREATE OR REPLACE VIEW {DB}.v_mimic_throughput AS
    SELECT date_trunc('second', ingest_ts) AS second, count(*) AS rows
    FROM {DB}.mimic_telemetry
    WHERE ingest_ts > now() - INTERVAL '5 minutes'
    GROUP BY 1 ORDER BY 1""",
]

# --------------------------------------------------------------------------- helpers


def setup(ch):
    for sql in TABLES + (PG_EXTRA + PG_VIEWS if KIND == "postgres" else VIEWS):
        ch.command(sql)
    log.info("mimic tables and views ready in %s", DB)


def now_utc():
    return dt.datetime.now(dt.timezone.utc)


def clear(ch):
    for t in ("mimic_session", "mimic_telemetry", "mimic_latest"):
        ch.command(f"TRUNCATE TABLE IF EXISTS {DB}.{t}")
    log.info("mimic tables cleared")


def list_sessions(ch):
    rows = ch.query(f"""
        SELECT s.session_id, s.year, s.event_name, s.session_name, t.n
        FROM (SELECT * FROM {DB}.sessions {FINAL} WHERE session_name IN ('Race', 'Sprint')) AS s
        INNER JOIN (SELECT session_id, count(*) AS n FROM {DB}.car_telemetry GROUP BY session_id) AS t
              USING (session_id)
        ORDER BY s.session_id""").result_rows
    print(f"{'session_id':>10}  {'year':4}  {'session':7}  {'samples':>9}  event")
    for sid, year, event, sname, n in rows:
        print(f"{sid:>10}  {year:4}  {sname:7}  {n:>9}  {event}")


class Session:
    """Everything about the source race needed to replay it."""

    def __init__(self, ch, session_id: int, from_lap: int):
        s = ch.query(f"SELECT year, event_name, session_name FROM {DB}.sessions {FINAL} "
                     f"WHERE session_id = {session_id}").result_rows
        if not s:
            sys.exit(f"session {session_id} not found in {DB}.sessions (try: python mimic_stream.py list)")
        self.id = session_id
        self.year, self.event, self.name = s[0]

        laps = ch.query_df(f"""
            SELECT driver_number, lap_number, lap_start_ms, lap_end_ms, coalesce(position, 0) AS position
            FROM {DB}.laps {FINAL} WHERE session_id = {session_id} AND lap_end_ms IS NOT NULL
            ORDER BY lap_end_ms""")
        if laps.empty:
            sys.exit(f"no laps loaded for session {session_id}")
        self.total_laps = int(laps.lap_number.max())
        lap_starts = laps[laps.lap_number == max(1, from_lap)].lap_start_ms.dropna()
        if lap_starts.empty:
            sys.exit(f"lap {from_lap} not found (session has {self.total_laps} laps)")
        self.start_ms = int(lap_starts.min())
        self.end_ms = int(laps.lap_end_ms.max())
        self.laps = laps[["driver_number", "lap_number", "lap_end_ms", "position"]].astype(
            {"driver_number": "int64", "lap_end_ms": "int64"})

        grid = ch.query(f"SELECT driver_number, coalesce(grid_position, 0) FROM {DB}.results {FINAL} "
                        f"WHERE session_id = {session_id}").result_rows
        self.grid = {int(d): int(g) for d, g in grid}

    def fetch(self, ch, a_ms: int, b_ms: int) -> pd.DataFrame:
        """Telemetry samples with session_time in [a, b), joined to the nearest earlier X/Y/Z
        position and the last completed lap (for lap number + race position)."""
        car = ch.query_df(f"""
            SELECT driver_number, session_time_ms, speed, rpm, gear, throttle, brake, drs
            FROM {DB}.car_telemetry
            WHERE session_id = {self.id} AND session_time_ms >= {a_ms} AND session_time_ms < {b_ms}
            ORDER BY session_time_ms""")
        if car.empty:
            return car
        pos = ch.query_df(f"""
            SELECT driver_number, session_time_ms, x, y, z FROM {DB}.position_data
            WHERE session_id = {self.id} AND session_time_ms >= {a_ms - 5000} AND session_time_ms < {b_ms}
            ORDER BY session_time_ms""")
        key = {"driver_number": "int64", "session_time_ms": "int64"}
        car, pos = car.astype(key), pos.astype(key)
        # nearest earlier position sample per driver (as-of join); no sample -> 0, as ClickHouse did
        df = pd.merge_asof(car.sort_values("session_time_ms"), pos.sort_values("session_time_ms"),
                           on="session_time_ms", by="driver_number", direction="backward")
        df[["x", "y", "z"]] = df[["x", "y", "z"]].astype(float).fillna(0.0)
        df = df.astype({"driver_number": "int64", "session_time_ms": "int64"})
        df = pd.merge_asof(df.sort_values("session_time_ms"), self.laps,
                           left_on="session_time_ms", right_on="lap_end_ms",
                           by="driver_number", direction="backward")
        completed = df.lap_number.fillna(0).astype("int64")
        df["lap"] = (completed + 1).clip(upper=self.total_laps).astype("uint16")
        grid = df.driver_number.map(self.grid).fillna(0)
        df["position"] = df.position.where(completed > 0, grid).fillna(0).astype("uint8")
        return df.drop(columns=["lap_number", "lap_end_ms"])


# --------------------------------------------------------------------------- stream mode

OUT_COLS = ["event_ts", "session_key", "session_id", "driver_number", "session_time_ms", "lap", "position",
            "speed", "rpm", "gear", "throttle", "brake", "drs", "x", "y", "z"]


def upsert_status(ch, key, src: Session, speed, status, started, lap=0, progress=0.0, rows=0):
    ch.insert(f"{DB}.mimic_session",
              [[key, src.id, src.year, src.event, src.name, speed, status, lap, src.total_laps,
                progress, rows, started, now_utc()]],
              column_names=["session_key", "session_id", "year", "event_name", "session_name", "speed",
                            "status", "current_lap", "total_laps", "progress", "rows_sent",
                            "started_at", "updated_at"])


def stream_once(ch, src: Session, speed: float, tick: float) -> bool:
    """Stream the race once. Returns False if interrupted (Ctrl-C)."""
    clear(ch)
    key = f"mimic-{src.id}-{int(time.time())}"
    t0_src, t0_wall = src.start_ms, now_utc()
    t0_mono = time.monotonic()
    span = max(1, src.end_ms - t0_src)
    log.info("streaming %s %s %s from session time %.0fs at %gx (~%.0f min wall-clock)  key=%s",
             src.year, src.event, src.name, t0_src / 1000, speed, span / 1000 / speed / 60, key)
    upsert_status(ch, key, src, speed, "streaming", t0_wall)

    buf = pd.DataFrame()
    fetched_to = t0_src           # source data pulled up to here (exclusive)
    sent_to = t0_src              # source data inserted up to here (exclusive)
    rows_sent, lap, last_status = 0, 0, 0.0
    try:
        while sent_to <= src.end_ms:
            target = t0_src + int((time.monotonic() - t0_mono) * speed * 1000)
            target = min(target, src.end_ms + 1)

            while fetched_to < target + FETCH_WINDOW_MS // 2 and fetched_to <= src.end_ms:
                nxt = fetched_to + FETCH_WINDOW_MS
                buf = pd.concat([buf, src.fetch(ch, fetched_to, nxt)], ignore_index=True)
                fetched_to = nxt

            if not buf.empty:
                due = buf.session_time_ms < target
                batch, buf = buf[due].copy(), buf[~due]
                if not batch.empty:
                    offset = pd.to_timedelta((batch.session_time_ms - t0_src) / speed, unit="ms")
                    batch["event_ts"] = pd.Timestamp(t0_wall) + offset
                    batch["session_key"] = key
                    batch["session_id"] = src.id
                    ch.insert_df(f"{DB}.mimic_telemetry", batch[OUT_COLS], settings=ASYNC)
                    if KIND == "postgres":
                        latest = batch.sort_values("event_ts").groupby("driver_number").tail(1)
                        ch.insert_df(f"{DB}.mimic_latest", latest[OUT_COLS])
                    rows_sent += len(batch)
                    lap = int(batch.lap.max())
            sent_to = target

            if time.monotonic() - last_status >= STATUS_EVERY_S:
                progress = min(1.0, (sent_to - t0_src) / span)
                upsert_status(ch, key, src, speed, "streaming", t0_wall, lap, progress, rows_sent)
                log.info("lap %d/%d  %5.1f%%  %d rows sent", lap, src.total_laps, progress * 100, rows_sent)
                last_status = time.monotonic()

            time.sleep(tick)
    except KeyboardInterrupt:
        upsert_status(ch, key, src, speed, "stopped", t0_wall, lap, (sent_to - t0_src) / span, rows_sent)
        log.info("stopped after %d rows", rows_sent)
        return False

    upsert_status(ch, key, src, speed, "finished", t0_wall, src.total_laps, 1.0, rows_sent)
    log.info("finished: %d rows sent", rows_sent)
    return True


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="mode", required=True)
    sub.add_parser("setup")
    sub.add_parser("list")
    sub.add_parser("clear")
    sp = sub.add_parser("stream")
    sp.add_argument("--session-id", type=int, required=True, help="e.g. 2024215 = 2024 São Paulo GP race")
    sp.add_argument("--speed", type=float, default=1.0, help="x real time (default 1 = real time)")
    sp.add_argument("--from-lap", type=int, default=1, help="start at this lap (default 1)")
    sp.add_argument("--tick", type=float, default=1.0, help="seconds between inserts (default 1)")
    sp.add_argument("--loop", action="store_true", help="restart from --from-lap when the race ends")
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")

    ch = connect()
    if args.mode == "list":
        list_sessions(ch)
        return
    setup(ch)
    if args.mode == "clear":
        clear(ch)
    elif args.mode == "stream":
        if args.speed <= 0:
            sys.exit("--speed must be > 0")
        src = Session(ch, args.session_id, args.from_lap)
        while stream_once(ch, src, args.speed, args.tick) and args.loop:
            log.info("looping: restarting in 5 s")
            time.sleep(5)


if __name__ == "__main__":
    main()
