#!/usr/bin/env python3
"""
f1_to_clickhouse.py - Load FastF1 data (plus optional OpenF1 team radio) into ClickHouse or PostgreSQL.

DB_TYPE=clickhouse (default) or postgres picks the database; see db.py for the connection settings.
Tables created in database `f1` (ClickHouse, override with CLICKHOUSE_DB) or schema `f1` (PostgreSQL,
override with F1_SCHEMA):
  sessions         one row per session (year, round, GP, session type, rules era)
  results          classification / driver + team info per session
  laps             every lap: times, sectors, speed traps, tyre compound/age, pit times
  car_telemetry    raw car channels ~4 Hz: speed, rpm, gear, throttle, brake, drs   (the big one)
  position_data    raw X/Y/Z track position ~4-5 Hz                                 (the other big one)
  lap_telemetry    merged telemetry for each driver's fastest lap per session, with
                   distance, derived longitudinal/lateral g-force and corner number
  weather          air/track temp, humidity, pressure, rain, wind (~1/min)
  race_control     flags, safety car, penalties, etc.
  track_status     green / yellow / SC / VSC / red periods
  circuit_corners  corner number, position and distance along the lap
  team_radio       OpenF1 team radio clip URLs (2023+, optional --radio)
  load_log         which sessions are loaded, so re-runs skip / resume

Usage (./install.sh and ./load.sh do this for you; settings come from .env):
  python f1_to_clickhouse.py --years 2024 --events Bahrain --sessions Q R --estimate   # size only
  python f1_to_clickhouse.py --years 2024 --events Bahrain --sessions Q R             # quick test
  python f1_to_clickhouse.py --years 2018-2026 --radio                               # everything
"""
from __future__ import annotations

import argparse
import datetime as dt
import logging
import os
import sys
import time

import numpy as np
import pandas as pd
import requests
import fastf1
from db import DB, FINAL, KIND, connect, human

log = logging.getLogger("f1load")

# --------------------------------------------------------------------------- schema

DDL = [
    f"CREATE DATABASE IF NOT EXISTS {DB}",

    f"""CREATE TABLE IF NOT EXISTS {DB}.sessions (
        session_id UInt32,                       -- year*1000 + round*10 + session_number
        year UInt16, round UInt8, session_number UInt8,
        era LowCardinality(String),
        event_name String, official_name String,
        country LowCardinality(String), location LowCardinality(String),
        event_format LowCardinality(String),
        session_name LowCardinality(String),     -- Practice 1, Qualifying, Sprint, Race ...
        start_ms Int64,
        start_utc DateTime64(3,'UTC') DEFAULT fromUnixTimestamp64Milli(start_ms,'UTC'),
        openf1_session_key Nullable(UInt32)
    ) ENGINE = ReplacingMergeTree ORDER BY session_id""",

    f"""CREATE TABLE IF NOT EXISTS {DB}.results (
        session_id UInt32, driver_number UInt16,
        abbreviation LowCardinality(String), full_name String, broadcast_name String,
        country_code LowCardinality(Nullable(String)),
        team_name LowCardinality(Nullable(String)), team_color Nullable(String),
        headshot_url Nullable(String),
        position Nullable(Float32), classified_position Nullable(String),
        grid_position Nullable(Float32), points Nullable(Float32),
        status LowCardinality(Nullable(String)),
        q1_ms Nullable(Int64), q2_ms Nullable(Int64), q3_ms Nullable(Int64),
        race_time_ms Nullable(Int64)
    ) ENGINE = ReplacingMergeTree ORDER BY (session_id, driver_number)""",

    f"""CREATE TABLE IF NOT EXISTS {DB}.laps (
        session_id UInt32, driver_number UInt16, driver LowCardinality(String),
        team LowCardinality(Nullable(String)),
        lap_number UInt16, stint Nullable(UInt8),
        lap_time_ms Nullable(Int64),
        sector1_ms Nullable(Int64), sector2_ms Nullable(Int64), sector3_ms Nullable(Int64),
        speed_i1 Nullable(Float32), speed_i2 Nullable(Float32),
        speed_fl Nullable(Float32), speed_st Nullable(Float32),
        compound LowCardinality(Nullable(String)), tyre_life Nullable(Float32),
        fresh_tyre Nullable(UInt8),
        pit_in_ms Nullable(Int64), pit_out_ms Nullable(Int64),
        lap_start_ms Nullable(Int64),            -- session time at lap start
        lap_end_ms Nullable(Int64),              -- session time at lap end
        track_status Nullable(String), position Nullable(Float32),
        is_personal_best Nullable(UInt8), deleted Nullable(UInt8),
        is_accurate Nullable(UInt8)
    ) ENGINE = ReplacingMergeTree ORDER BY (session_id, driver_number, lap_number)""",

    f"""CREATE TABLE IF NOT EXISTS {DB}.car_telemetry (
        session_id UInt32, driver_number UInt16,
        ts_ms Int64,
        ts DateTime64(3,'UTC') DEFAULT fromUnixTimestamp64Milli(ts_ms,'UTC'),
        session_time_ms Int64,
        speed Float32, rpm Float32, gear UInt8, throttle Float32,
        brake UInt8, drs UInt8
    ) ENGINE = MergeTree
      PARTITION BY intDiv(session_id, 1000)
      ORDER BY (session_id, driver_number, session_time_ms)""",

    f"""CREATE TABLE IF NOT EXISTS {DB}.position_data (
        session_id UInt32, driver_number UInt16,
        ts_ms Int64,
        ts DateTime64(3,'UTC') DEFAULT fromUnixTimestamp64Milli(ts_ms,'UTC'),
        session_time_ms Int64,
        x Float32, y Float32, z Float32,          -- 1/10 metre units (FastF1 native)
        on_track UInt8
    ) ENGINE = MergeTree
      PARTITION BY intDiv(session_id, 1000)
      ORDER BY (session_id, driver_number, session_time_ms)""",

    f"""CREATE TABLE IF NOT EXISTS {DB}.lap_telemetry (
        session_id UInt32, driver_number UInt16, lap_number UInt16,
        sample UInt32, session_time_ms Int64, time_in_lap_ms Int64,
        distance_m Float32, rel_distance Float32,
        speed Float32, rpm Float32, gear UInt8, throttle Float32, brake UInt8, drs UInt8,
        x Float32, y Float32, z Float32,
        g_long Float32, g_lat Float32, g_total Float32,   -- derived, smoothed
        corner_number Nullable(UInt8)
    ) ENGINE = MergeTree
      PARTITION BY intDiv(session_id, 1000)
      ORDER BY (session_id, driver_number, lap_number, sample)""",

    f"""CREATE TABLE IF NOT EXISTS {DB}.weather (
        session_id UInt32, session_time_ms Int64,
        air_temp Nullable(Float32), track_temp Nullable(Float32),
        humidity Nullable(Float32), pressure Nullable(Float32),
        rainfall Nullable(UInt8), wind_direction Nullable(Float32), wind_speed Nullable(Float32)
    ) ENGINE = MergeTree ORDER BY (session_id, session_time_ms)""",

    f"""CREATE TABLE IF NOT EXISTS {DB}.race_control (
        session_id UInt32, ts_ms Nullable(Int64),
        category LowCardinality(Nullable(String)), message String,
        status Nullable(String), flag LowCardinality(Nullable(String)),
        scope LowCardinality(Nullable(String)), sector Nullable(Float32),
        driver_number Nullable(String), lap Nullable(Float32)
    ) ENGINE = MergeTree ORDER BY session_id""",

    f"""CREATE TABLE IF NOT EXISTS {DB}.track_status (
        session_id UInt32, session_time_ms Int64,
        status LowCardinality(String), message LowCardinality(String)
    ) ENGINE = MergeTree ORDER BY (session_id, session_time_ms)""",

    f"""CREATE TABLE IF NOT EXISTS {DB}.circuit_corners (
        session_id UInt32, corner_number UInt8, letter String,
        x Float32, y Float32, angle Float32, distance_m Float32, rotation Float32
    ) ENGINE = ReplacingMergeTree ORDER BY (session_id, corner_number, letter)""",

    f"""CREATE TABLE IF NOT EXISTS {DB}.team_radio (
        session_id UInt32, driver_number UInt16, ts_ms Int64,
        ts DateTime64(3,'UTC') DEFAULT fromUnixTimestamp64Milli(ts_ms,'UTC'),
        recording_url String
    ) ENGINE = ReplacingMergeTree ORDER BY (session_id, driver_number, ts_ms)""",

    # Fill by hand: which years share a comparable track layout, for fair era comparisons.
    f"""CREATE TABLE IF NOT EXISTS {DB}.circuit_layout_version (
        location String, from_year UInt16, to_year UInt16, layout_version UInt8, note String
    ) ENGINE = ReplacingMergeTree ORDER BY (location, from_year)""",

    f"""CREATE TABLE IF NOT EXISTS {DB}.load_log (
        session_id UInt32, status LowCardinality(String), detail String,
        car_rows UInt64, pos_rows UInt64, loaded_at DateTime DEFAULT now()
    ) ENGINE = ReplacingMergeTree(loaded_at) ORDER BY session_id""",
]

DATA_TABLES = ["results", "laps", "car_telemetry", "position_data", "lap_telemetry",
               "weather", "race_control", "track_status", "circuit_corners", "team_radio"]

# --------------------------------------------------------------------------- helpers


def era_for(year: int) -> str:
    if year <= 2021:
        return "2017-21 high-downforce"
    if year <= 2025:
        return "2022-25 ground-effect"
    return "2026 active-aero / 50-50 PU"


def td_ms(s: pd.Series) -> pd.Series:
    """Timedelta -> integer milliseconds (nullable)."""
    return (s.dt.total_seconds() * 1000).round().astype("Int64")


EPOCH = pd.Timestamp("1970-01-01")


def dt_ms(s: pd.Series) -> pd.Series:
    """Naive-UTC datetime -> epoch milliseconds (nullable)."""
    s = pd.to_datetime(s)
    if getattr(s.dt, "tz", None) is not None:
        s = s.dt.tz_convert("UTC").dt.tz_localize(None)
    return td_ms(s - EPOCH)


def insert(client, table: str, df: pd.DataFrame, fill_numeric: bool = False):
    """Insert a DataFrame, converting NaN/NaT/NA -> NULL and numpy scalars -> python.
    fill_numeric=True fills NaN in float columns with 0 (for non-Nullable telemetry columns)."""
    if df is None or df.empty:
        return 0
    if fill_numeric:
        fc = df.select_dtypes(include="float").columns
        df = df.copy()
        df[fc] = df[fc].fillna(0.0)
    cols = []
    for c in df.columns:
        s = df[c]
        cols.append(s.astype(object).where(s.notna(), None).tolist())
    client.insert(f"{DB}.{table}", cols, column_names=list(df.columns), column_oriented=True)
    return len(df)


def as_u8(s):
    return s.astype("boolean").astype("Int64") if s is not None else None


# --------------------------------------------------------------------------- derived g-force


def add_gforce(tel: pd.DataFrame, corners: pd.DataFrame | None) -> pd.DataFrame:
    """Longitudinal g from dv/dt, lateral g from v * yaw-rate (heading change of X/Y path).
    FastF1 data is ~4 Hz, so values are smoothed estimates, not sensor readings."""
    tel = tel.copy()
    t = tel["Time"].dt.total_seconds().to_numpy()
    keep = np.concatenate([[True], np.diff(t) > 1e-3])      # drop duplicate timestamps
    tel = tel.loc[keep].reset_index(drop=True)
    t = t[keep]
    v = tel["Speed"].to_numpy(dtype=float) / 3.6              # m/s
    x = tel["X"].to_numpy(dtype=float) / 10.0                 # FastF1 units are 1/10 m
    y = tel["Y"].to_numpy(dtype=float) / 10.0

    def smooth(a, w=5):
        return pd.Series(a).rolling(w, center=True, min_periods=1).median() \
                           .rolling(w, center=True, min_periods=1).mean().to_numpy()

    if len(t) < 5:
        tel["g_long"] = tel["g_lat"] = tel["g_total"] = 0.0
    else:
        g_long = np.gradient(smooth(v), t) / 9.81
        heading = np.unwrap(np.arctan2(np.gradient(smooth(y)), np.gradient(smooth(x))))
        yaw_rate = np.gradient(smooth(heading), t)
        g_lat = v * yaw_rate / 9.81
        g_long = np.clip(smooth(g_long), -6.5, 3.0)
        g_lat = np.clip(smooth(g_lat), -7.0, 7.0)
        tel["g_long"] = g_long
        tel["g_lat"] = g_lat
        tel["g_total"] = np.sqrt(g_long ** 2 + g_lat ** 2)

    tel["corner_number"] = pd.NA
    if corners is not None and not corners.empty and "Distance" in tel:
        cd = corners["Distance"].to_numpy(dtype=float)
        cn = corners["Number"].to_numpy()
        d = tel["Distance"].to_numpy(dtype=float)
        idx = np.abs(d[:, None] - cd[None, :]).argmin(axis=1)
        near = np.abs(d - cd[idx]) <= 75                     # within 75 m of the apex marker
        tel["corner_number"] = pd.array(np.where(near, cn[idx], -1), dtype="Int64")
        tel.loc[~near, "corner_number"] = pd.NA
    return tel


# --------------------------------------------------------------------------- OpenF1 radio

_openf1_cache: dict[int, list] = {}


def openf1_session_key(year: int, start_utc: pd.Timestamp) -> int | None:
    if year < 2023:
        return None
    if year not in _openf1_cache:
        r = requests.get("https://api.openf1.org/v1/sessions", params={"year": year}, timeout=30)
        r.raise_for_status()
        _openf1_cache[year] = r.json()
    best, best_diff = None, dt.timedelta(hours=2)
    for s in _openf1_cache[year]:
        start = pd.Timestamp(s["date_start"]).tz_convert("UTC").tz_localize(None)
        diff = abs(start - start_utc)
        if diff < best_diff:
            best, best_diff = s["session_key"], diff
    return best


def load_radio(client, session_id: int, key: int):
    r = requests.get("https://api.openf1.org/v1/team_radio", params={"session_key": key}, timeout=30)
    r.raise_for_status()
    rows = r.json()
    if not rows:
        return 0
    df = pd.DataFrame(rows)
    out = pd.DataFrame({
        "session_id": session_id,
        "driver_number": df["driver_number"].astype(int),
        "ts_ms": dt_ms(pd.to_datetime(df["date"], utc=True, format="ISO8601")),
        "recording_url": df["recording_url"].astype(str),
    })
    return insert(client, "team_radio", out)


# --------------------------------------------------------------------------- one session


def load_session(client, year, rnd, sess_no, sess_name, start_utc, event, args, wipe):
    session_id = year * 1000 + rnd * 10 + sess_no
    tag = f"{year} R{rnd:02d} {event['EventName']} - {sess_name} [{session_id}]"

    s = fastf1.get_session(year, rnd, sess_name)
    s.load(laps=True, telemetry=not args.no_telemetry, weather=True, messages=True)

    # wipe partial data only if this session was attempted before (avoids needless mutations)
    if wipe:
        for t in DATA_TABLES + ["sessions"]:
            client.command(f"DELETE FROM {DB}.{t} WHERE session_id = {session_id}")
    insert(client, "load_log", pd.DataFrame([{
        "session_id": session_id, "status": "started", "detail": tag, "car_rows": 0, "pos_rows": 0}]))

    # sessions ----------------------------------------------------------------
    of1 = None
    if args.radio:
        try:
            of1 = openf1_session_key(year, start_utc)
        except Exception as e:
            log.warning("OpenF1 lookup failed for %s: %s", tag, e)
    insert(client, "sessions", pd.DataFrame([{
        "session_id": session_id, "year": year, "round": rnd, "session_number": sess_no,
        "era": era_for(year), "event_name": event["EventName"],
        "official_name": event.get("OfficialEventName", "") or "",
        "country": event["Country"], "location": event["Location"],
        "event_format": event.get("EventFormat", "") or "", "session_name": sess_name,
        "start_ms": int((start_utc - EPOCH).total_seconds() * 1000),
        "openf1_session_key": of1,
    }]))

    # results -------------------------------------------------------------------
    res = s.results
    if res is not None and not res.empty:
        insert(client, "results", pd.DataFrame({
            "session_id": session_id,
            "driver_number": pd.to_numeric(res["DriverNumber"], errors="coerce").fillna(0).astype(int),
            "abbreviation": res["Abbreviation"].fillna(""),
            "full_name": res["FullName"].fillna(""),
            "broadcast_name": res["BroadcastName"].fillna(""),
            "country_code": res.get("CountryCode"),
            "team_name": res["TeamName"], "team_color": res["TeamColor"],
            "headshot_url": res.get("HeadshotUrl"),
            "position": res["Position"], "classified_position": res["ClassifiedPosition"],
            "grid_position": res["GridPosition"], "points": res["Points"],
            "status": res["Status"],
            "q1_ms": td_ms(res["Q1"]), "q2_ms": td_ms(res["Q2"]), "q3_ms": td_ms(res["Q3"]),
            "race_time_ms": td_ms(res["Time"]),
        }))

    # laps --------------------------------------------------------------------------
    laps = s.laps
    if laps is not None and not laps.empty:
        insert(client, "laps", pd.DataFrame({
            "session_id": session_id,
            "driver_number": pd.to_numeric(laps["DriverNumber"], errors="coerce").fillna(0).astype(int),
            "driver": laps["Driver"].fillna(""), "team": laps["Team"],
            "lap_number": laps["LapNumber"].fillna(0).astype(int),
            "stint": laps["Stint"].astype("Int64"),
            "lap_time_ms": td_ms(laps["LapTime"]),
            "sector1_ms": td_ms(laps["Sector1Time"]), "sector2_ms": td_ms(laps["Sector2Time"]),
            "sector3_ms": td_ms(laps["Sector3Time"]),
            "speed_i1": laps["SpeedI1"], "speed_i2": laps["SpeedI2"],
            "speed_fl": laps["SpeedFL"], "speed_st": laps["SpeedST"],
            "compound": laps["Compound"], "tyre_life": laps["TyreLife"],
            "fresh_tyre": as_u8(laps["FreshTyre"]),
            "pit_in_ms": td_ms(laps["PitInTime"]), "pit_out_ms": td_ms(laps["PitOutTime"]),
            "lap_start_ms": td_ms(laps["LapStartTime"]), "lap_end_ms": td_ms(laps["Time"]),
            "track_status": laps["TrackStatus"], "position": laps["Position"],
            "is_personal_best": as_u8(laps["IsPersonalBest"]),
            "deleted": as_u8(laps["Deleted"]) if "Deleted" in laps else None,
            "is_accurate": as_u8(laps["IsAccurate"]),
        }))

    # weather / race control / track status -------------------------------------------
    w = s.weather_data
    if w is not None and not w.empty:
        insert(client, "weather", pd.DataFrame({
            "session_id": session_id, "session_time_ms": td_ms(w["Time"]),
            "air_temp": w["AirTemp"], "track_temp": w["TrackTemp"], "humidity": w["Humidity"],
            "pressure": w["Pressure"], "rainfall": as_u8(w["Rainfall"]),
            "wind_direction": w["WindDirection"], "wind_speed": w["WindSpeed"],
        }))
    rc = s.race_control_messages
    if rc is not None and not rc.empty:
        insert(client, "race_control", pd.DataFrame({
            "session_id": session_id, "ts_ms": dt_ms(rc["Time"]),
            "category": rc.get("Category"), "message": rc["Message"].fillna(""),
            "status": rc.get("Status"), "flag": rc.get("Flag"), "scope": rc.get("Scope"),
            "sector": rc.get("Sector"),
            "driver_number": rc.get("RacingNumber").astype(object) if "RacingNumber" in rc else None,
            "lap": rc.get("Lap"),
        }))
    ts = s.track_status
    if ts is not None and not ts.empty:
        insert(client, "track_status", pd.DataFrame({
            "session_id": session_id, "session_time_ms": td_ms(ts["Time"]).fillna(0),
            "status": ts["Status"].astype(str), "message": ts["Message"].astype(str),
        }))

    # circuit corners ----------------------------------------------------------------------
    corners = None
    try:
        ci = s.get_circuit_info()
        corners = ci.corners
        insert(client, "circuit_corners", pd.DataFrame({
            "session_id": session_id, "corner_number": corners["Number"].astype(int),
            "letter": corners["Letter"].fillna("").astype(str),
            "x": corners["X"], "y": corners["Y"], "angle": corners["Angle"],
            "distance_m": corners["Distance"], "rotation": float(ci.rotation),
        }))
    except Exception as e:
        log.info("no circuit info for %s: %s", tag, e)

    # raw telemetry -------------------------------------------------------------------------
    car_rows = pos_rows = 0
    if not args.no_telemetry:
        for drv, cd in (s.car_data or {}).items():
            if cd is None or cd.empty:
                continue
            car_rows += insert(client, "car_telemetry", pd.DataFrame({
                "session_id": session_id, "driver_number": int(drv),
                "ts_ms": dt_ms(cd["Date"]), "session_time_ms": td_ms(cd["SessionTime"]),
                "speed": cd["Speed"].astype(float), "rpm": cd["RPM"].astype(float),
                "gear": cd["nGear"].fillna(0).astype(int).clip(0, 9),
                "throttle": cd["Throttle"].astype(float),
                "brake": cd["Brake"].fillna(False).astype(bool).astype(int),
                "drs": cd["DRS"].fillna(0).astype(int).clip(0, 255),
            }).dropna(subset=["ts_ms", "session_time_ms"]), fill_numeric=True)
        for drv, pdx in (s.pos_data or {}).items():
            if pdx is None or pdx.empty:
                continue
            pos_rows += insert(client, "position_data", pd.DataFrame({
                "session_id": session_id, "driver_number": int(drv),
                "ts_ms": dt_ms(pdx["Date"]), "session_time_ms": td_ms(pdx["SessionTime"]),
                "x": pdx["X"].astype(float), "y": pdx["Y"].astype(float), "z": pdx["Z"].astype(float),
                "on_track": (pdx["Status"] == "OnTrack").astype(int),
            }).dropna(subset=["ts_ms", "session_time_ms"]), fill_numeric=True)

        # fastest lap (or all laps) merged telemetry with g-force + corners -----------------
        if args.lap_telemetry != "none" and laps is not None and not laps.empty:
            for drv in laps["DriverNumber"].dropna().unique():
                dl = laps.pick_drivers(drv)
                targets = [dl.pick_fastest()] if args.lap_telemetry == "fastest" \
                    else [lap for _, lap in dl.iterlaps()]
                for lap in targets:
                    if lap is None or (hasattr(lap, "empty") and lap.empty) or pd.isna(lap.get("LapTime")):
                        continue
                    try:
                        tel = lap.get_telemetry()
                    except Exception as e:
                        log.debug("lap telemetry failed %s #%s: %s", drv, lap.get("LapNumber"), e)
                        continue
                    if tel is None or tel.empty:
                        continue
                    tel = add_gforce(tel, corners)
                    insert(client, "lap_telemetry", pd.DataFrame({
                        "session_id": session_id, "driver_number": int(drv),
                        "lap_number": int(lap["LapNumber"]),
                        "sample": np.arange(len(tel)),
                        "session_time_ms": td_ms(tel["SessionTime"]).fillna(0),
                        "time_in_lap_ms": td_ms(tel["Time"]).fillna(0),
                        "distance_m": tel["Distance"].astype(float),
                        "rel_distance": tel["RelativeDistance"].astype(float),
                        "speed": tel["Speed"].astype(float), "rpm": tel["RPM"].astype(float),
                        "gear": tel["nGear"].fillna(0).astype(int).clip(0, 9),
                        "throttle": tel["Throttle"].astype(float),
                        "brake": tel["Brake"].fillna(False).astype(bool).astype(int),
                        "drs": tel["DRS"].fillna(0).astype(int).clip(0, 255),
                        "x": tel["X"].astype(float), "y": tel["Y"].astype(float),
                        "z": tel["Z"].astype(float),
                        "g_long": tel["g_long"], "g_lat": tel["g_lat"], "g_total": tel["g_total"],
                        "corner_number": tel["corner_number"],
                    }), fill_numeric=True)

    # team radio ------------------------------------------------------------------------------
    if args.radio and of1:
        try:
            load_radio(client, session_id, of1)
        except Exception as e:
            log.warning("team radio failed for %s: %s", tag, e)

    insert(client, "load_log", pd.DataFrame([{
        "session_id": session_id, "status": "ok", "detail": tag,
        "car_rows": car_rows, "pos_rows": pos_rows}]))
    log.info("OK  %s  car=%s pos=%s", tag, f"{car_rows:,}", f"{pos_rows:,}")


# --------------------------------------------------------------------------- main


def parse_years(spec: str):
    out = []
    for part in spec.split(","):
        if "-" in part:
            a, b = part.split("-")
            out += list(range(int(a), int(b) + 1))
        else:
            out.append(int(part))
    return out


SESSION_ALIASES = {"FP1": "Practice 1", "FP2": "Practice 2", "FP3": "Practice 3",
                   "Q": "Qualifying", "SQ": "Sprint Qualifying", "SS": "Sprint Shootout",
                   "S": "Sprint", "R": "Race"}


# --------------------------------------------------------------------------- size estimate

# Rough telemetry rows (car_telemetry + position_data) per session when nothing comparable is loaded
# yet. Measured: 2024 Sao Paulo race = 1.83M rows. FastF1 streams the whole live-timing window, so
# a 1-hour session still has a good share of a race's rows. Replaced by real averages once loaded.
DEFAULT_TELEMETRY_ROWS = {"Race": 1_830_000, "Sprint": 900_000, "Qualifying": 1_100_000,
                          "Sprint Qualifying": 900_000, "Sprint Shootout": 900_000}
DEFAULT_PRACTICE_ROWS = 1_100_000
OTHER_ROWS = 3_000                   # results, laps, weather, race control ... per session
LAP_TELEMETRY_ROWS = {"fastest": 11_000, "all": 600_000, "none": 0}   # per session
BYTES_PER_ROW = {"clickhouse": 20, "postgres": 150}     # on disk incl. indexes, measured
DOWNLOAD_MB = {"telemetry": 100, "no-telemetry": 15}    # FastF1 download per session (cached)
SECONDS_PER_SESSION = {"telemetry": 60, "no-telemetry": 15}


def estimate(client, plan, args):
    """Print what a load would add, before loading it."""
    observed, bytes_per_row = {}, BYTES_PER_ROW[KIND]
    try:
        for name, rows in client.query(f"""
                SELECT s.session_name, avg(l.car_rows + l.pos_rows)
                FROM {DB}.load_log AS l {FINAL} JOIN {DB}.sessions AS s {FINAL} ON s.session_id = l.session_id
                WHERE l.status = 'ok' AND l.car_rows > 0 GROUP BY s.session_name""").result_rows:
            observed[name] = int(rows)
        sizes = {t: (r, b) for t, r, b in client.table_sizes()}
        tel_rows = sum(sizes.get(t, (0, 0))[0] for t in ("car_telemetry", "position_data"))
        tel_bytes = sum(sizes.get(t, (0, 0))[1] for t in ("car_telemetry", "position_data"))
        if tel_rows > 500_000:
            bytes_per_row = tel_bytes / tel_rows
    except Exception:
        pass                                            # nothing loaded yet: use the defaults

    mode = "no-telemetry" if args.no_telemetry else "telemetry"
    total_rows = 0
    print(f"\n{len(plan)} session(s) to load into {'PostgreSQL' if KIND == 'postgres' else 'ClickHouse'} ({DB}):\n")
    for year, rnd, _, name, _, ev, sid in plan:
        tel = 0
        if not args.no_telemetry:
            tel = observed.get(name) or DEFAULT_TELEMETRY_ROWS.get(name, DEFAULT_PRACTICE_ROWS)
            tel += LAP_TELEMETRY_ROWS[args.lap_telemetry]
        rows = tel + OTHER_ROWS
        total_rows += rows
        if len(plan) <= 40:
            print(f"  {year} R{rnd:02d} {ev['EventName'][:30]:<30} {name:<18} ~{rows / 1e6:5.2f}M rows")
    if len(plan) > 40:                                  # summarise instead of listing every session
        events = {(p[0], p[1]) for p in plan}
        by_type = pd.Series([p[3] for p in plan]).value_counts()
        print(f"  {len(events)} events, {len(plan)} sessions:")
        for name, n in by_type.items():
            print(f"    {n:4d} x {name}")
    basis = "averages of sessions already loaded" if observed else "typical sizes"
    print(f"\n  Total:     ~{total_rows / 1e6:,.1f}M rows, ~{human(total_rows * bytes_per_row)} in the database"
          f"\n  Download:  ~{human(len(plan) * DOWNLOAD_MB[mode] * 1024 ** 2)} into the FastF1 cache ({args.cache})"
          f"\n  Time:      ~{max(1, round(len(plan) * SECONDS_PER_SESSION[mode] / 60))} min, more if Formula 1's servers are slow"
          f"\n  (Estimate from {basis}; actual sizes vary by session length.)\n")


# --------------------------------------------------------------------------- main


def plan_sessions(client, args):
    """Sessions matching the filters that have happened and aren't loaded yet."""
    log_rows = []
    try:
        log_rows = client.query(f"SELECT session_id, status FROM {DB}.load_log {FINAL}").result_rows
    except Exception:
        pass                                            # first run: no load_log yet
    attempted = {r[0] for r in log_rows}
    done = set() if args.reload else {r[0] for r in log_rows if r[1] == "ok"}
    wanted = {SESSION_ALIASES.get(x.upper(), x) for x in args.sessions} if args.sessions else None
    now = pd.Timestamp.now(tz="UTC").tz_localize(None)

    plan, skipped = [], 0
    for year in parse_years(args.years):
        sched = fastf1.get_event_schedule(year, include_testing=False)
        for _, ev in sched.iterrows():
            rnd = int(ev["RoundNumber"])
            if args.events and not any(f.lower() in f"{ev['EventName']} {ev['Location']} {ev['Country']}".lower()
                                       for f in args.events):
                continue
            for n in range(1, 6):
                name = ev.get(f"Session{n}")
                start = ev.get(f"Session{n}DateUtc")
                if not isinstance(name, str) or not name or pd.isna(start):
                    continue
                if wanted and name not in wanted:
                    continue
                start = pd.Timestamp(start)
                if start > now - pd.Timedelta(hours=3):
                    continue                                # hasn't happened / data not published yet
                sid = year * 1000 + rnd * 10 + n
                if sid in done:
                    skipped += 1
                    continue
                plan.append((year, rnd, n, name, start, ev, sid))
    if skipped:
        log.info("%d matching session(s) already loaded - skipping (use --reload to load again)", skipped)
    return plan, attempted


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--years", default="2018-2026", help="e.g. 2024 or 2018-2026 or 2019,2023,2026")
    ap.add_argument("--events", nargs="*", help="filter by event/location/country substring, e.g. Bahrain Monza")
    ap.add_argument("--sessions", nargs="*",
                    help="only these sessions: FP1 FP2 FP3 Q SQ S R (default: all)")
    ap.add_argument("--no-telemetry", action="store_true", help="skip car/position telemetry (fast, small)")
    ap.add_argument("--lap-telemetry", choices=["fastest", "all", "none"], default="fastest",
                    help="merged per-lap telemetry with g-force: fastest lap per driver (default), all laps, or none")
    ap.add_argument("--radio", action="store_true", help="also load OpenF1 team radio (2023+)")
    ap.add_argument("--reload", action="store_true", help="reload sessions already marked ok")
    ap.add_argument("--estimate", action="store_true", help="only show what would be loaded and its size")
    ap.add_argument("--cache", default=os.path.expanduser("~/.fastf1_cache"))
    ap.add_argument("-v", "--verbose", action="store_true")
    args = ap.parse_args()

    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO,
                        format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("fastf1").setLevel(logging.WARNING)

    os.makedirs(args.cache, exist_ok=True)
    fastf1.Cache.enable_cache(args.cache)

    client = connect()
    plan, attempted = plan_sessions(client, args)
    if args.estimate:
        if plan:
            estimate(client, plan, args)
        else:
            print("\nNothing to load: every matching session is already loaded (or hasn't happened yet).\n")
        return

    for stmt in DDL:
        client.command(stmt)

    for year, rnd, n, name, start, ev, sid in plan:
        for attempt in range(3):
            try:
                load_session(client, year, rnd, n, name, start, ev, args,
                             wipe=(sid in attempted) or attempt > 0)
                break
            except KeyboardInterrupt:
                raise
            except Exception as e:
                log.warning("FAIL %s R%02d %s (attempt %d): %s", year, rnd, name, attempt + 1, e)
                if attempt == 2:
                    insert(client, "load_log", pd.DataFrame([{
                        "session_id": sid, "status": "failed", "detail": str(e)[:500],
                        "car_rows": 0, "pos_rows": 0}]))
                else:
                    time.sleep(30 * (attempt + 1))

    if KIND == "postgres" and plan:
        client.command(f"ANALYZE {DB}.car_telemetry")   # fresh planner stats + row counts for status
        client.command(f"ANALYZE {DB}.position_data")
    log.info("Done. Check progress with: ./load.sh status")


if __name__ == "__main__":
    main()
