#!/usr/bin/env python3
"""
live_standings.py - Championship standings (final + live) for the F1 data app.

Creates in ClickHouse or PostgreSQL (database / schema f1, see db.py):
  Views over the data you already loaded
    v_session_points                 points per driver per Race/Sprint (fills gaps where points are NULL)
    v_driver_standings               final/current driver standings per season
    v_constructor_standings          final/current constructor standings per season
    v_driver_standings_by_round      cumulative points + position after every round (progression chart)
  Live tables (written by this script while streaming)
    live_session                     the session being streamed (one row per session, latest wins)
    live_position_events             every position change, timestamped (append-only)
    live_drivers                     number -> code / name / team / colour for the live session
  Live views (what the app polls)
    v_live_driver_standings          standings before the session + provisional points from live positions
    v_live_constructor_standings     same for constructors

Modes
  python live_standings.py setup                                   # create/refresh tables + views only
  python live_standings.py replay --session-id 2024215 --speed 30  # replay a loaded race as if live (demo)
  python live_standings.py openf1                                  # real live data via OpenF1 MQTT (paid)
  python live_standings.py clear                                   # delete all live data

Env: DB_TYPE and the connection settings in db.py (./install.sh writes them to .env)
     OPENF1_USERNAME, OPENF1_PASSWORD for openf1 mode
Deps: pip install -r requirements.txt   (paho-mqtt only needed for openf1)
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import logging
import os
import ssl
import sys
import threading
import time

import requests

from db import DB, FINAL, KIND, connect

log = logging.getLogger("live")

RACE_PTS = "[25,18,15,12,10,8,6,4,2,1]"
SPRINT_PTS = "[8,7,6,5,4,3,2,1,0,0]"

# --------------------------------------------------------------------------- schema

TABLES = [
    f"""CREATE TABLE IF NOT EXISTS {DB}.live_session (
        live_session_key String,
        source LowCardinality(String),              -- replay | openf1
        year UInt16,
        event_name String,
        session_type LowCardinality(String),        -- Race | Sprint
        start_utc DateTime64(3,'UTC'),
        status LowCardinality(String),              -- live | finished
        laps_completed UInt16 DEFAULT 0,
        total_laps UInt16 DEFAULT 0,
        updated_at DateTime64(3,'UTC')
    ) ENGINE = ReplacingMergeTree(updated_at) ORDER BY live_session_key""",

    f"""CREATE TABLE IF NOT EXISTS {DB}.live_position_events (
        live_session_key String,
        driver_number UInt16,
        position UInt8,
        lap UInt16 DEFAULT 0,
        ts DateTime64(3,'UTC')
    ) ENGINE = MergeTree ORDER BY (live_session_key, ts, driver_number)""",

    f"""CREATE TABLE IF NOT EXISTS {DB}.live_drivers (
        live_session_key String,
        driver_number UInt16,
        driver String, driver_full String, team String, team_color String,
        updated_at DateTime64(3,'UTC')
    ) ENGINE = ReplacingMergeTree(updated_at) ORDER BY (live_session_key, driver_number)""",
]

VIEWS = [
    # ---------------------------------------------------------------- per-session points
    f"""CREATE OR REPLACE VIEW {DB}.v_session_points AS
    SELECT s.year AS year, s.round AS round, s.session_id AS session_id, s.session_name AS session_name,
           s.event_name AS event_name, s.start_utc AS start_utc,
           r.driver_number AS driver_number, r.abbreviation AS driver, r.full_name AS driver_full,
           ifNull(r.team_name, '') AS team,
           multiIf(ifNull(r.team_color, '') = '', '', startsWith(r.team_color, '#'), r.team_color,
                   concat('#', r.team_color)) AS team_color,
           r.position AS finish_position, r.grid_position AS grid_position,
           toFloat64(coalesce(r.points,
               if(s.session_name = 'Race',
                  arrayElement({RACE_PTS}, toUInt8(least(ifNull(r.position, 99), 99))),
                  arrayElement({SPRINT_PTS}, toUInt8(least(ifNull(r.position, 99), 99)))), 0)) AS pts,
           r.points IS NULL AS pts_estimated
    FROM {DB}.results AS r FINAL
    INNER JOIN {DB}.sessions AS s FINAL ON r.session_id = s.session_id
    WHERE s.session_name IN ('Race', 'Sprint')""",

    # ---------------------------------------------------------------- final / current standings
    f"""CREATE OR REPLACE VIEW {DB}.v_driver_standings AS
    SELECT year,
           row_number() OVER (PARTITION BY year ORDER BY points DESC, wins DESC, podiums DESC) AS position,
           driver, driver_number, driver_full, team, team_color, teams,
           points, wins, podiums, sprint_wins, races, last_round
    FROM (
        SELECT year, driver,
               argMax(driver_number, start_utc) AS driver_number,
               argMax(driver_full, start_utc)   AS driver_full,
               argMax(team, start_utc)          AS team,
               argMax(team_color, start_utc)    AS team_color,
               groupUniqArray(sp.team)          AS teams,   -- sp.: not the argMax alias above
               sum(pts)                                                        AS points,
               countIf(session_name = 'Race' AND finish_position = 1)          AS wins,
               countIf(session_name = 'Race' AND finish_position <= 3)         AS podiums,
               countIf(session_name = 'Sprint' AND finish_position = 1)        AS sprint_wins,
               countIf(session_name = 'Race')                                  AS races,
               max(round)                                                      AS last_round
        FROM {DB}.v_session_points AS sp
        GROUP BY year, driver)""",

    f"""CREATE OR REPLACE VIEW {DB}.v_constructor_standings AS
    SELECT year,
           row_number() OVER (PARTITION BY year ORDER BY points DESC, wins DESC, podiums DESC) AS position,
           team, team_color, drivers, points, wins, podiums, last_round
    FROM (
        SELECT year, team,
               argMax(team_color, start_utc)                            AS team_color,
               groupUniqArray(driver)                                   AS drivers,
               sum(pts)                                                 AS points,
               countIf(session_name = 'Race' AND finish_position = 1)   AS wins,
               countIf(session_name = 'Race' AND finish_position <= 3)  AS podiums,
               max(round)                                               AS last_round
        FROM {DB}.v_session_points
        GROUP BY year, team)""",

    f"""CREATE OR REPLACE VIEW {DB}.v_driver_standings_by_round AS
    SELECT year, round, event_name, driver, team, team_color, round_points, points,
           row_number() OVER (PARTITION BY year, round ORDER BY points DESC) AS position
    FROM (
        SELECT year, round, event_name, driver, team, team_color, round_points,
               sum(round_points) OVER (PARTITION BY year, driver ORDER BY round
                                       ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS points
        FROM (
            SELECT year, round, any(event_name) AS event_name, driver,
                   argMax(team, start_utc) AS team, argMax(team_color, start_utc) AS team_color,
                   sum(pts) AS round_points
            FROM {DB}.v_session_points
            GROUP BY year, round, driver))""",

    # ---------------------------------------------------------------- live
    f"""CREATE OR REPLACE VIEW {DB}.v_live_driver_standings AS
    WITH
    -- plain String (not LowCardinality) so the scalar subqueries below return NULL instead of
    -- erroring when no live session has been streamed yet; the view then returns no rows
    cur AS (SELECT live_session_key, year, CAST(session_type AS String) AS session_type, event_name,
                   CAST(status AS String) AS status, start_utc, laps_completed, total_laps, updated_at
            FROM {DB}.live_session FINAL ORDER BY updated_at DESC LIMIT 1),
    base AS (SELECT p.driver AS driver,
                    argMax(p.driver_number, p.start_utc) AS base_number,
                    argMax(p.driver_full, p.start_utc)   AS b_full,
                    argMax(p.team, p.start_utc)          AS b_team,
                    argMax(p.team_color, p.start_utc)    AS b_color,
                    sum(p.pts)                           AS base_points,
                    countIf(p.session_name = 'Race' AND p.finish_position = 1) AS wins
             FROM {DB}.v_session_points AS p CROSS JOIN cur
             WHERE p.year = cur.year AND p.start_utc < cur.start_utc
             GROUP BY p.driver),
    latest AS (SELECT e.driver_number AS driver_number,
                      argMax(e.position, e.ts) AS live_position, max(e.ts) AS last_update
               FROM {DB}.live_position_events AS e
               WHERE e.live_session_key = (SELECT live_session_key FROM cur)
               GROUP BY e.driver_number),
    live AS (SELECT if(ifNull(d.driver, '') != '', d.driver, ifNull(bm.driver, '')) AS driver,
                    l.driver_number AS live_number, l.live_position AS live_position,
                    l.last_update AS last_update,
                    ifNull(d.driver_full, '') AS l_full, ifNull(d.team, '') AS l_team,
                    ifNull(d.team_color, '') AS l_color,
                    toFloat64(if(l.live_position BETWEEN 1 AND 10,
                        if((SELECT session_type FROM cur) = 'Sprint',
                           arrayElement({SPRINT_PTS}, l.live_position),
                           arrayElement({RACE_PTS}, l.live_position)), 0)) AS live_points
             FROM latest AS l
             LEFT JOIN (SELECT * FROM {DB}.live_drivers FINAL
                        WHERE live_session_key = (SELECT live_session_key FROM cur)) AS d
                    ON d.driver_number = l.driver_number
             LEFT JOIN base AS bm ON bm.base_number = l.driver_number),
    merged AS (SELECT if(ifNull(b.driver, '') != '', b.driver, ifNull(lv.driver, '')) AS driver,
                      if(ifNull(lv.live_number, 0) > 0, lv.live_number, ifNull(b.base_number, 0)) AS driver_number,
                      if(ifNull(lv.l_full, '') != '', lv.l_full, ifNull(b.b_full, '')) AS driver_full,
                      if(ifNull(lv.l_team, '') != '', lv.l_team, ifNull(b.b_team, '')) AS team,
                      if(ifNull(lv.l_color, '') NOT IN ('', '#'), lv.l_color, ifNull(b.b_color, '')) AS team_color,
                      ifNull(b.base_points, 0) AS points_before,
                      ifNull(lv.live_points, 0) AS live_points,
                      ifNull(b.base_points, 0) + ifNull(lv.live_points, 0) AS points,
                      lv.live_position AS live_position,
                      ifNull(b.wins, 0) + if((SELECT session_type FROM cur) = 'Race'
                                             AND ifNull(lv.live_position, 0) = 1, 1, 0) AS wins,
                      lv.last_update AS last_update
               FROM base AS b FULL OUTER JOIN live AS lv ON b.driver = lv.driver)
    SELECT row_number() OVER (ORDER BY points DESC, wins DESC)               AS position,
           row_number() OVER (ORDER BY points_before DESC, wins DESC)        AS position_before,
           toInt32(position_before) - toInt32(position)                      AS positions_gained,
           driver, driver_number, driver_full, team, team_color,
           points_before, live_points, points, live_position, wins, last_update,
           (SELECT live_session_key FROM cur) AS live_session_key,
           (SELECT event_name FROM cur)       AS event_name,
           (SELECT session_type FROM cur)     AS session_type,
           (SELECT status FROM cur)           AS status,
           (SELECT laps_completed FROM cur)   AS laps_completed,
           (SELECT total_laps FROM cur)       AS total_laps
    FROM merged
    WHERE driver != ''""",

    f"""CREATE OR REPLACE VIEW {DB}.v_live_constructor_standings AS
    WITH
    cur AS (SELECT year, start_utc FROM {DB}.live_session FINAL ORDER BY updated_at DESC LIMIT 1),
    base AS (SELECT p.team AS team, argMax(p.team_color, p.start_utc) AS b_color, sum(p.pts) AS base_points,
                    countIf(p.session_name = 'Race' AND p.finish_position = 1) AS wins
             FROM {DB}.v_session_points AS p CROSS JOIN cur
             WHERE p.year = cur.year AND p.start_utc < cur.start_utc
             GROUP BY p.team),
    live AS (SELECT team, any(team_color) AS l_color, sum(live_points) AS live_points,
                    countIf(live_position = 1 AND session_type = 'Race') AS live_wins,
                    groupArray(driver) AS drivers, max(last_update) AS last_update
             FROM {DB}.v_live_driver_standings GROUP BY team)
    SELECT row_number() OVER (ORDER BY points DESC, wins DESC)        AS position,
           row_number() OVER (ORDER BY points_before DESC, wins DESC) AS position_before,
           toInt32(position_before) - toInt32(position)               AS positions_gained,
           team, team_color, drivers, points_before, live_points, points, wins, last_update
    FROM (SELECT if(ifNull(b.team, '') != '', b.team, ifNull(l.team, '')) AS team,
                 if(ifNull(l.l_color, '') NOT IN ('', '#'), l.l_color, ifNull(b.b_color, '')) AS team_color,
                 l.drivers AS drivers,
                 ifNull(b.base_points, 0) AS points_before, ifNull(l.live_points, 0) AS live_points,
                 ifNull(b.base_points, 0) + ifNull(l.live_points, 0) AS points,
                 ifNull(b.wins, 0) + ifNull(l.live_wins, 0) AS wins, l.last_update AS last_update
          FROM base AS b FULL OUTER JOIN live AS l ON b.team = l.team)
    WHERE team != ''""",
]

# PostgreSQL versions of VIEWS: same names and columns.
PG_RACE_PTS = "ARRAY" + RACE_PTS
PG_SPRINT_PTS = "ARRAY" + SPRINT_PTS


def pg_latest(col, order="start_utc", alias=""):
    """ClickHouse argMax(col, order) -> value of col on the row with the latest `order`."""
    return f"(array_agg({alias}{col} ORDER BY {alias}{order} DESC))[1]"


def pg_color(col, empty="''"):
    return (f"CASE WHEN coalesce({col}, '') = '' THEN {empty} WHEN {col} LIKE '#%' THEN {col} "
            f"ELSE '#' || {col} END")


PG_VIEWS = [
    f"""CREATE OR REPLACE VIEW {DB}.v_session_points AS
    SELECT s.year AS year, s.round AS round, s.session_id AS session_id, s.session_name AS session_name,
           s.event_name AS event_name, s.start_utc AS start_utc,
           r.driver_number AS driver_number, r.abbreviation AS driver, r.full_name AS driver_full,
           coalesce(r.team_name, '') AS team,
           {pg_color('r.team_color')} AS team_color,
           r.position AS finish_position, r.grid_position AS grid_position,
           coalesce(r.points::float8,
               (CASE WHEN s.session_name = 'Race'
                     THEN ({PG_RACE_PTS})[least(coalesce(r.position, 99), 99)::int]
                     ELSE ({PG_SPRINT_PTS})[least(coalesce(r.position, 99), 99)::int] END)::float8,
               0) AS pts,
           r.points IS NULL AS pts_estimated
    FROM {DB}.results AS r
    INNER JOIN {DB}.sessions AS s ON r.session_id = s.session_id
    WHERE s.session_name IN ('Race', 'Sprint')""",

    f"""CREATE OR REPLACE VIEW {DB}.v_driver_standings AS
    SELECT year,
           row_number() OVER (PARTITION BY year ORDER BY points DESC, wins DESC, podiums DESC) AS position,
           driver, driver_number, driver_full, team, team_color, teams,
           points, wins, podiums, sprint_wins, races, last_round
    FROM (
        SELECT year, driver,
               {pg_latest('driver_number')} AS driver_number,
               {pg_latest('driver_full')}   AS driver_full,
               {pg_latest('team')}          AS team,
               {pg_latest('team_color')}    AS team_color,
               array_agg(DISTINCT team)     AS teams,
               sum(pts)                                                             AS points,
               count(*) FILTER (WHERE session_name = 'Race' AND finish_position = 1)   AS wins,
               count(*) FILTER (WHERE session_name = 'Race' AND finish_position <= 3)  AS podiums,
               count(*) FILTER (WHERE session_name = 'Sprint' AND finish_position = 1) AS sprint_wins,
               count(*) FILTER (WHERE session_name = 'Race')                          AS races,
               max(round)                                                             AS last_round
        FROM {DB}.v_session_points
        GROUP BY year, driver) AS d""",

    f"""CREATE OR REPLACE VIEW {DB}.v_constructor_standings AS
    SELECT year,
           row_number() OVER (PARTITION BY year ORDER BY points DESC, wins DESC, podiums DESC) AS position,
           team, team_color, drivers, points, wins, podiums, last_round
    FROM (
        SELECT year, team,
               {pg_latest('team_color')}                                             AS team_color,
               array_agg(DISTINCT driver)                                            AS drivers,
               sum(pts)                                                              AS points,
               count(*) FILTER (WHERE session_name = 'Race' AND finish_position = 1)  AS wins,
               count(*) FILTER (WHERE session_name = 'Race' AND finish_position <= 3) AS podiums,
               max(round)                                                            AS last_round
        FROM {DB}.v_session_points
        GROUP BY year, team) AS c""",

    f"""CREATE OR REPLACE VIEW {DB}.v_driver_standings_by_round AS
    SELECT year, round, event_name, driver, team, team_color, round_points, points,
           row_number() OVER (PARTITION BY year, round ORDER BY points DESC) AS position
    FROM (
        SELECT year, round, event_name, driver, team, team_color, round_points,
               sum(round_points) OVER (PARTITION BY year, driver ORDER BY round
                                       ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS points
        FROM (
            SELECT year, round, min(event_name) AS event_name, driver,
                   {pg_latest('team')} AS team, {pg_latest('team_color')} AS team_color,
                   sum(pts) AS round_points
            FROM {DB}.v_session_points
            GROUP BY year, round, driver) AS a) AS b""",

    f"""CREATE OR REPLACE VIEW {DB}.v_live_driver_standings AS
    WITH
    cur AS (SELECT live_session_key, year, session_type, event_name, status, start_utc,
                   laps_completed, total_laps, updated_at
            FROM {DB}.live_session ORDER BY updated_at DESC LIMIT 1),
    base AS (SELECT p.driver AS driver,
                    {pg_latest('driver_number', alias='p.')} AS base_number,
                    {pg_latest('driver_full', alias='p.')}   AS b_full,
                    {pg_latest('team', alias='p.')}          AS b_team,
                    {pg_latest('team_color', alias='p.')}    AS b_color,
                    sum(p.pts)                               AS base_points,
                    count(*) FILTER (WHERE p.session_name = 'Race' AND p.finish_position = 1) AS wins
             FROM {DB}.v_session_points AS p CROSS JOIN cur
             WHERE p.year = cur.year AND p.start_utc < cur.start_utc
             GROUP BY p.driver),
    latest AS (SELECT DISTINCT ON (e.driver_number)
                      e.driver_number AS driver_number, e.position AS live_position, e.ts AS last_update
               FROM {DB}.live_position_events AS e
               WHERE e.live_session_key = (SELECT live_session_key FROM cur)
               ORDER BY e.driver_number, e.ts DESC),
    live AS (SELECT CASE WHEN coalesce(d.driver, '') <> '' THEN d.driver ELSE coalesce(bm.driver, '') END AS driver,
                    l.driver_number AS live_number, l.live_position AS live_position,
                    l.last_update AS last_update,
                    coalesce(d.driver_full, '') AS l_full, coalesce(d.team, '') AS l_team,
                    coalesce(d.team_color, '') AS l_color,
                    (CASE WHEN l.live_position BETWEEN 1 AND 10 THEN
                          CASE WHEN (SELECT session_type FROM cur) = 'Sprint'
                               THEN ({PG_SPRINT_PTS})[l.live_position]
                               ELSE ({PG_RACE_PTS})[l.live_position] END
                          ELSE 0 END)::float8 AS live_points
             FROM latest AS l
             LEFT JOIN (SELECT * FROM {DB}.live_drivers
                        WHERE live_session_key = (SELECT live_session_key FROM cur)) AS d
                    ON d.driver_number = l.driver_number
             LEFT JOIN base AS bm ON bm.base_number = l.driver_number),
    merged AS (SELECT CASE WHEN coalesce(b.driver, '') <> '' THEN b.driver ELSE coalesce(lv.driver, '') END AS driver,
                      CASE WHEN coalesce(lv.live_number, 0) > 0 THEN lv.live_number
                           ELSE coalesce(b.base_number, 0) END AS driver_number,
                      CASE WHEN coalesce(lv.l_full, '') <> '' THEN lv.l_full ELSE coalesce(b.b_full, '') END AS driver_full,
                      CASE WHEN coalesce(lv.l_team, '') <> '' THEN lv.l_team ELSE coalesce(b.b_team, '') END AS team,
                      CASE WHEN coalesce(lv.l_color, '') NOT IN ('', '#') THEN lv.l_color
                           ELSE coalesce(b.b_color, '') END AS team_color,
                      coalesce(b.base_points, 0) AS points_before,
                      coalesce(lv.live_points, 0) AS live_points,
                      coalesce(b.base_points, 0) + coalesce(lv.live_points, 0) AS points,
                      lv.live_position AS live_position,
                      coalesce(b.wins, 0) + CASE WHEN (SELECT session_type FROM cur) = 'Race'
                                                  AND coalesce(lv.live_position, 0) = 1 THEN 1 ELSE 0 END AS wins,
                      lv.last_update AS last_update
               FROM base AS b FULL OUTER JOIN live AS lv ON b.driver = lv.driver)
    SELECT row_number() OVER (ORDER BY points DESC, wins DESC)                AS position,
           row_number() OVER (ORDER BY points_before DESC, wins DESC)         AS position_before,
           (row_number() OVER (ORDER BY points_before DESC, wins DESC)
            - row_number() OVER (ORDER BY points DESC, wins DESC))::int       AS positions_gained,
           driver, driver_number, driver_full, team, team_color,
           points_before, live_points, points, live_position, wins, last_update,
           (SELECT live_session_key FROM cur) AS live_session_key,
           (SELECT event_name FROM cur)       AS event_name,
           (SELECT session_type FROM cur)     AS session_type,
           (SELECT status FROM cur)           AS status,
           (SELECT laps_completed FROM cur)   AS laps_completed,
           (SELECT total_laps FROM cur)       AS total_laps
    FROM merged
    WHERE driver <> ''""",

    f"""CREATE OR REPLACE VIEW {DB}.v_live_constructor_standings AS
    WITH
    cur AS (SELECT year, start_utc FROM {DB}.live_session ORDER BY updated_at DESC LIMIT 1),
    base AS (SELECT p.team AS team, {pg_latest('team_color', alias='p.')} AS b_color,
                    sum(p.pts) AS base_points,
                    count(*) FILTER (WHERE p.session_name = 'Race' AND p.finish_position = 1) AS wins
             FROM {DB}.v_session_points AS p CROSS JOIN cur
             WHERE p.year = cur.year AND p.start_utc < cur.start_utc
             GROUP BY p.team),
    live AS (SELECT team, min(team_color) AS l_color, sum(live_points) AS live_points,
                    count(*) FILTER (WHERE live_position = 1 AND session_type = 'Race') AS live_wins,
                    array_agg(driver) AS drivers, max(last_update) AS last_update
             FROM {DB}.v_live_driver_standings GROUP BY team)
    SELECT row_number() OVER (ORDER BY points DESC, wins DESC)        AS position,
           row_number() OVER (ORDER BY points_before DESC, wins DESC) AS position_before,
           (row_number() OVER (ORDER BY points_before DESC, wins DESC)
            - row_number() OVER (ORDER BY points DESC, wins DESC))::int AS positions_gained,
           team, team_color, drivers, points_before, live_points, points, wins, last_update
    FROM (SELECT CASE WHEN coalesce(b.team, '') <> '' THEN b.team ELSE coalesce(l.team, '') END AS team,
                 CASE WHEN coalesce(l.l_color, '') NOT IN ('', '#') THEN l.l_color
                      ELSE coalesce(b.b_color, '') END AS team_color,
                 l.drivers AS drivers,
                 coalesce(b.base_points, 0) AS points_before, coalesce(l.live_points, 0) AS live_points,
                 coalesce(b.base_points, 0) + coalesce(l.live_points, 0) AS points,
                 coalesce(b.wins, 0) + coalesce(l.live_wins, 0) AS wins, l.last_update AS last_update
          FROM base AS b FULL OUTER JOIN live AS l ON b.team = l.team) AS x
    WHERE team <> ''""",
]


def setup(ch):
    for sql in TABLES + (PG_VIEWS if KIND == "postgres" else VIEWS):
        ch.command(sql)
    log.info("tables and views ready in %s", DB)


def now_utc():
    return dt.datetime.now(dt.timezone.utc)


def upsert_session(ch, key, source, year, event, stype, start, status, laps=0, total=0):
    ch.insert(f"{DB}.live_session",
              [[key, source, year, event, stype, start, status, laps, total, now_utc()]],
              column_names=["live_session_key", "source", "year", "event_name", "session_type",
                            "start_utc", "status", "laps_completed", "total_laps", "updated_at"])


def insert_positions(ch, key, rows):
    """rows: list of (driver_number, position, lap, ts)"""
    if rows:
        ch.insert(f"{DB}.live_position_events", [[key, *r] for r in rows],
                  column_names=["live_session_key", "driver_number", "position", "lap", "ts"])


def insert_drivers(ch, key, rows):
    """rows: list of (number, code, full, team, color)"""
    if rows:
        ts = now_utc()
        ch.insert(f"{DB}.live_drivers", [[key, *r, ts] for r in rows],
                  column_names=["live_session_key", "driver_number", "driver", "driver_full",
                                "team", "team_color", "updated_at"])


# --------------------------------------------------------------------------- replay mode


def replay(ch, session_id: int, speed: float):
    """Re-play a race already loaded by f1_to_clickhouse.py, lap by lap, as if it were live."""
    s = ch.query(f"SELECT year, event_name, session_name, start_utc FROM {DB}.sessions {FINAL} "
                 f"WHERE session_id = {session_id}").result_rows
    if not s:
        sys.exit(f"session {session_id} not found in {DB}.sessions")
    year, event, stype, start = s[0]
    if stype not in ("Race", "Sprint"):
        sys.exit(f"session {session_id} is a {stype}; replay needs a Race or Sprint")
    key = f"replay-{session_id}"

    res = ch.query(f"SELECT driver_number, abbreviation, full_name, coalesce(team_name,''), "
                   f"coalesce(team_color,''), grid_position, position FROM {DB}.results {FINAL} "
                   f"WHERE session_id = {session_id}").result_rows
    laps = ch.query(f"SELECT lap_number, driver_number, position, lap_time_ms FROM {DB}.laps {FINAL} "
                    f"WHERE session_id = {session_id} AND position IS NOT NULL "
                    f"ORDER BY lap_number").result_rows
    if not laps:
        sys.exit("no lap positions for that session - load it with f1_to_clickhouse.py first")

    total = max(l[0] for l in laps)
    by_lap: dict[int, dict[int, int]] = {}
    lap_time: dict[int, list[int]] = {}
    for lap, num, pos, ms in laps:
        by_lap.setdefault(lap, {})[num] = int(pos)
        if pos == 1 and ms:
            lap_time.setdefault(lap, []).append(ms)

    # clean slate for this replay key
    for t in ("live_position_events", "live_drivers"):
        ch.command(f"DELETE FROM {DB}.{t} WHERE live_session_key = '{key}'")
    insert_drivers(ch, key, [(n, a, f, t, c if c.startswith("#") or not c else f"#{c}")
                             for n, a, f, t, c, _, _ in res])

    # starting grid (pit-lane starters, grid 0, go to the back)
    grid = sorted(res, key=lambda r: (r[5] is None or r[5] <= 0, r[5] or 99))
    last = {r[0]: (0, i + 1) for i, r in enumerate(grid)}          # num -> (last lap seen, position)
    upsert_session(ch, key, "replay", year, event, stype, start, "live", 0, total)
    insert_positions(ch, key, [(n, p, 0, now_utc()) for n, (_, p) in last.items()])
    log.info("REPLAY %s %s %s - %d laps at %sx", year, event, stype, total, speed)

    current = {n: p for n, (_, p) in last.items()}
    for lap in range(1, total + 1):
        secs = (lap_time.get(lap, [90_000])[0] / 1000) / speed
        time.sleep(max(0.5, secs))
        for num, pos in by_lap.get(lap, {}).items():
            last[num] = (lap, pos)
        # running cars by position this lap, then retired cars by how far they got
        order = sorted(last, key=lambda n: (-last[n][0], last[n][1]))
        new = {n: i + 1 for i, n in enumerate(order)}
        changed = [(n, p, lap, now_utc()) for n, p in new.items() if current.get(n) != p]
        insert_positions(ch, key, changed)
        current = new
        upsert_session(ch, key, "replay", year, event, stype, start, "live", lap, total)
        leader = next(n for n, p in new.items() if p == 1)
        log.info("lap %2d/%d  leader #%s  %d position changes", lap, total, leader, len(changed))

    # official classification (includes post-race penalties)
    final = [(n, int(p), total, now_utc()) for n, *_, p in res if p]
    insert_positions(ch, key, final)
    upsert_session(ch, key, "replay", year, event, stype, start, "finished", total, total)
    log.info("replay finished")


# --------------------------------------------------------------------------- OpenF1 live mode

OPENF1 = "https://api.openf1.org"


class OpenF1Live:
    """Streams OpenF1 position/session/driver updates via MQTT into ClickHouse.
    Needs a paid OpenF1 account (live data is sponsor-only); historical REST is free."""

    def __init__(self, ch):
        self.ch = ch
        self.user = os.environ.get("OPENF1_USERNAME") or sys.exit("Set OPENF1_USERNAME / OPENF1_PASSWORD")
        self.pw = os.environ.get("OPENF1_PASSWORD", "")
        self.token, self.token_exp = None, 0.0
        self.session = None                  # dict for current Race/Sprint session
        self.buf: list = []
        self.lock = threading.Lock()

    # -- auth / REST
    def get_token(self):
        if self.token and time.time() < self.token_exp - 300:
            return self.token
        r = requests.post(f"{OPENF1}/token", data={"username": self.user, "password": self.pw}, timeout=30)
        r.raise_for_status()
        j = r.json()
        self.token = j["access_token"]
        self.token_exp = time.time() + int(j.get("expires_in", 3600))
        return self.token

    def rest(self, path, **params):
        r = requests.get(f"{OPENF1}/v1/{path}", params=params,
                         headers={"Authorization": f"Bearer {self.get_token()}"}, timeout=30)
        r.raise_for_status()
        return r.json()

    # -- session handling
    @staticmethod
    def key(sk):
        return f"openf1-{sk}"

    def set_session(self, s: dict):
        if s.get("session_name") not in ("Race", "Sprint"):
            log.info("latest OpenF1 session is %s - waiting for a Race or Sprint", s.get("session_name"))
            self.session = None
            return
        if self.session and self.session["session_key"] == s["session_key"]:
            return
        self.session = s
        k = self.key(s["session_key"])
        start = dt.datetime.fromisoformat(s["date_start"]).astimezone(dt.timezone.utc)
        event = f"{s.get('country_name', '')} {s['session_name']}".strip()
        upsert_session(self.ch, k, "openf1", int(s["year"]), event, s["session_name"], start, "live")
        drivers = self.rest("drivers", session_key=s["session_key"])
        insert_drivers(self.ch, k, [(d["driver_number"], d.get("name_acronym") or "", d.get("full_name") or "",
                                     d.get("team_name") or "", f"#{d['team_colour']}" if d.get("team_colour") else "")
                                    for d in drivers])
        pos = self.rest("position", session_key=s["session_key"])
        insert_positions(self.ch, k, [(p["driver_number"], p["position"], 0,
                                       dt.datetime.fromisoformat(p["date"]).astimezone(dt.timezone.utc))
                                      for p in pos])
        log.info("LIVE %s (%s) - %d drivers, %d position rows seeded", event, k, len(drivers), len(pos))

    def check_finished(self):
        s = self.session
        if s and s.get("date_end"):
            end = dt.datetime.fromisoformat(s["date_end"]).astimezone(dt.timezone.utc)
            if now_utc() > end + dt.timedelta(minutes=10):
                start = dt.datetime.fromisoformat(s["date_start"]).astimezone(dt.timezone.utc)
                upsert_session(self.ch, self.key(s["session_key"]), "openf1", int(s["year"]),
                               f"{s.get('country_name', '')} {s['session_name']}".strip(),
                               s["session_name"], start, "finished")
                log.info("session finished - run f1_to_clickhouse.py to load official results")
                self.session = None

    # -- MQTT
    def on_connect(self, client, userdata, flags, reason_code, properties=None):
        log.info("MQTT connected (%s)", reason_code)
        for t in ("v1/position", "v1/sessions", "v1/drivers"):
            client.subscribe(t)

    def on_message(self, client, userdata, msg):
        try:
            d = json.loads(msg.payload)
        except ValueError:
            return
        if msg.topic == "v1/sessions":
            self.set_session(d)
        elif not self.session or d.get("session_key") != self.session["session_key"]:
            return
        elif msg.topic == "v1/position":
            ts = dt.datetime.fromisoformat(d["date"]).astimezone(dt.timezone.utc)
            with self.lock:
                self.buf.append((d["driver_number"], d["position"], 0, ts))
        elif msg.topic == "v1/drivers":
            insert_drivers(self.ch, self.key(d["session_key"]), [(
                d["driver_number"], d.get("name_acronym") or "", d.get("full_name") or "",
                d.get("team_name") or "", f"#{d['team_colour']}" if d.get("team_colour") else "")])

    def flush_loop(self):
        while True:
            time.sleep(1)
            with self.lock:
                rows, self.buf = self.buf, []
            if rows and self.session:
                insert_positions(self.ch, self.key(self.session["session_key"]), rows)
                upsert_session(self.ch, self.key(self.session["session_key"]), "openf1",
                               int(self.session["year"]),
                               f"{self.session.get('country_name', '')} {self.session['session_name']}".strip(),
                               self.session["session_name"],
                               dt.datetime.fromisoformat(self.session["date_start"]).astimezone(dt.timezone.utc),
                               "live")
                log.info("%d position updates", len(rows))
            self.check_finished()

    def run(self):
        import paho.mqtt.client as mqtt

        latest = self.rest("sessions", session_key="latest")
        if latest:
            self.set_session(latest[0])
        threading.Thread(target=self.flush_loop, daemon=True).start()

        while True:                                       # reconnect with a fresh token each hour
            client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
            client.username_pw_set(self.user, self.get_token())
            client.tls_set(cert_reqs=ssl.CERT_REQUIRED, tls_version=ssl.PROTOCOL_TLS_CLIENT)
            client.on_connect = self.on_connect
            client.on_message = self.on_message
            client.connect("mqtt.openf1.org", 8883, 60)
            client.loop_start()
            while time.time() < self.token_exp - 300:
                time.sleep(10)
            client.loop_stop()
            client.disconnect()
            log.info("refreshing OpenF1 token")


# --------------------------------------------------------------------------- main


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="mode", required=True)
    sub.add_parser("setup")
    rp = sub.add_parser("replay")
    rp.add_argument("--session-id", type=int, required=True, help="e.g. 2024215 = 2024 Brazil race")
    rp.add_argument("--speed", type=float, default=30, help="x real time (default 30: ~3 s per lap)")
    sub.add_parser("openf1")
    sub.add_parser("clear")
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")

    ch = connect()
    setup(ch)
    if args.mode == "replay":
        replay(ch, args.session_id, args.speed)
    elif args.mode == "openf1":
        OpenF1Live(ch).run()
    elif args.mode == "clear":
        for t in ("live_session", "live_position_events", "live_drivers"):
            ch.command(f"TRUNCATE TABLE {DB}.{t}")
        log.info("live tables cleared")


if __name__ == "__main__":
    main()
