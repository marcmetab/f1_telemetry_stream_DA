#!/usr/bin/env python3
"""
build_driver_table.py - Create/refresh f1.driver: one row per driver who raced in a season.

Sources
  FastF1 race results (per round): driver number, code, names, team, team colour,
                                   headshot, country code, grid/finish/status
  Jolpica (Ergast successor):      date of birth, nationality, permanent number,
                                   Wikipedia URL, final championship standings

Usage (same env vars as f1_to_clickhouse.py):
  python build_driver_table.py                 # 2024
  python build_driver_table.py --season 2023   # any other season, adds rows alongside
"""
from __future__ import annotations

import argparse
import datetime as dt
import logging
import os
import sys
import time

import pandas as pd
import requests
import fastf1
import clickhouse_connect

DB = os.environ.get("CLICKHOUSE_DB", "f1")
JOLPICA = "https://api.jolpi.ca/ergast/f1"
log = logging.getLogger("driver")

DDL = f"""
CREATE TABLE IF NOT EXISTS {DB}.driver (
    season                 UInt16,
    driver_number          UInt16,                 -- number raced that season (e.g. VER = 1)
    driver                 LowCardinality(String), -- 3-letter code, e.g. VER
    driver_full            String,                 -- Max Verstappen
    first_name             String,
    last_name              String,
    broadcast_name         String,                 -- M VERSTAPPEN
    driver_id              String,                 -- Jolpica/Ergast id, e.g. max_verstappen
    permanent_number       Nullable(UInt16),       -- career number (VER = 33)
    team                   LowCardinality(String), -- last team that season
    teams                  Array(String),          -- all teams that season (mid-season swaps)
    team_color             String,                 -- hex, e.g. #3671C6
    country_code           LowCardinality(String), -- NED
    nationality            LowCardinality(String), -- Dutch
    date_of_birth          Nullable(Date),
    age_at_season_start    Nullable(UInt8),
    headshot_url           String,
    wikipedia_url          String,
    championship_position  Nullable(UInt8),
    championship_points    Float32,                -- incl. sprint points
    wins                   UInt8,
    podiums                UInt8,
    pole_starts            UInt8,                  -- started from P1 on the grid
    races_entered          UInt8,
    races_started          UInt8,
    dnfs                   UInt8,
    best_finish            Nullable(UInt8),
    avg_finish             Nullable(Float32),      -- classified finishes only
    avg_grid               Nullable(Float32),
    positions_gained       Int16,                  -- sum of (grid - finish) over classified races
    race_points            Float32,                -- Grand Prix points only
    first_round            UInt8,
    last_round             UInt8,
    full_season            UInt8,                  -- 1 if entered every round
    updated_at             DateTime DEFAULT now()
) ENGINE = ReplacingMergeTree(updated_at)
ORDER BY (season, driver_number)
"""


# --------------------------------------------------------------------------- fetch


def jolpica(path: str, tries: int = 6) -> dict:
    """GET from Jolpica, backing off on 429 (its rate limit is shared with FastF1's own calls)."""
    for attempt in range(tries):
        r = requests.get(f"{JOLPICA}/{path}", params={"limit": 100}, timeout=30)
        if r.status_code == 429 and attempt < tries - 1:
            wait = int(r.headers.get("Retry-After", 0) or 0) or 5 * 2 ** attempt
            log.info("Jolpica rate limit, retrying %s in %ss", path, wait)
            time.sleep(wait)
            continue
        r.raise_for_status()
        return r.json()["MRData"]


def fetch_race_results(season: int) -> pd.DataFrame:
    """FastF1 race results for every completed round (results only - fast)."""
    sched = fastf1.get_event_schedule(season, include_testing=False)
    now = pd.Timestamp.now(tz="UTC").tz_localize(None)
    frames = []
    for _, ev in sched.iterrows():
        rnd = int(ev["RoundNumber"])
        race_start = next((ev.get(f"Session{n}DateUtc") for n in range(1, 6)
                           if ev.get(f"Session{n}") == "Race"), None)
        if race_start is None or pd.isna(race_start) or pd.Timestamp(race_start) > now:
            continue
        s = fastf1.get_session(season, rnd, "R")
        s.load(laps=False, telemetry=False, weather=False, messages=False)
        res = s.results.copy()
        res["Round"] = rnd
        frames.append(res)
        log.info("round %2d %s: %d drivers", rnd, ev["EventName"], len(res))
    if not frames:
        sys.exit(f"No completed races found for {season}")
    return pd.concat(frames, ignore_index=True)


def fetch_jolpica(season: int) -> tuple[pd.DataFrame, pd.DataFrame]:
    drivers = pd.DataFrame(jolpica(f"{season}/drivers.json")["DriverTable"]["Drivers"])
    lists = jolpica(f"{season}/driverStandings.json")["StandingsTable"]["StandingsLists"]
    rows = []
    for st in (lists[-1]["DriverStandings"] if lists else []):
        rows.append({"driverId": st["Driver"]["driverId"],
                     "champ_pos": int(st["position"]) if st.get("position") else None,
                     "champ_points": float(st["points"])})
    return drivers, pd.DataFrame(rows, columns=["driverId", "champ_pos", "champ_points"])


# --------------------------------------------------------------------------- build


def build(season: int, res: pd.DataFrame, bio: pd.DataFrame, standings: pd.DataFrame) -> pd.DataFrame:
    res = res.copy()
    res["num"] = pd.to_numeric(res["DriverNumber"], errors="coerce").astype("Int64")
    res["fin"] = pd.to_numeric(res["ClassifiedPosition"], errors="coerce")      # NaN if R/D/E/W/N
    res["grid"] = pd.to_numeric(res["GridPosition"], errors="coerce")
    res["pts"] = pd.to_numeric(res["Points"], errors="coerce").fillna(0)
    res["started"] = res["ClassifiedPosition"].astype(str) != "W"
    res = res.sort_values(["num", "Round"])

    bio = bio.set_index("driverId") if not bio.empty else bio
    stand = standings.set_index("driverId") if not standings.empty else standings
    total_rounds = res["Round"].nunique()
    season_start = dt.date(season, 3, 1)

    out = []
    for num, g in res.groupby("num"):
        last = g.iloc[-1]
        fin = g["fin"].dropna()
        started = g[g["started"]]
        classified = g.dropna(subset=["fin"])
        classified = classified[classified["grid"] > 0]            # pit-lane starts have grid 0
        did = last.get("DriverId") or ""
        b = bio.loc[did] if (not bio.empty and did in bio.index) else {}
        sd = stand.loc[did] if (not stand.empty and did in stand.index) else {}

        dob = pd.to_datetime(b.get("dateOfBirth"), errors="coerce") if len(b) else pd.NaT
        dob = None if pd.isna(dob) else dob.date()
        age = None
        if dob:
            age = season_start.year - dob.year - ((season_start.month, season_start.day) < (dob.month, dob.day))
        perm = pd.to_numeric(b.get("permanentNumber"), errors="coerce") if len(b) else None
        color = str(last.get("TeamColor") or "").strip()

        out.append({
            "season": season,
            "driver_number": int(num),
            "driver": last["Abbreviation"],
            "driver_full": last["FullName"],
            "first_name": last["FirstName"],
            "last_name": last["LastName"],
            "broadcast_name": last["BroadcastName"],
            "driver_id": did,
            "permanent_number": None if perm is None or pd.isna(perm) else int(perm),
            "team": last["TeamName"],
            "teams": list(dict.fromkeys(g["TeamName"].dropna().tolist())),
            "team_color": f"#{color}" if color and not color.startswith("#") else color,
            "country_code": str(last.get("CountryCode") or ""),
            "nationality": str(b.get("nationality", "")) if len(b) else "",
            "date_of_birth": dob,
            "age_at_season_start": age,
            "headshot_url": str(last.get("HeadshotUrl") or ""),
            "wikipedia_url": str(b.get("url", "")) if len(b) else "",
            "championship_position": int(sd["champ_pos"]) if len(sd) and pd.notna(sd["champ_pos"]) else None,
            "championship_points": float(sd["champ_points"]) if len(sd) else float(g["pts"].sum()),
            "wins": int((g["fin"] == 1).sum()),
            "podiums": int((g["fin"] <= 3).sum()),
            "pole_starts": int((g["grid"] == 1).sum()),
            "races_entered": int(len(g)),
            "races_started": int(len(started)),
            "dnfs": int(started["fin"].isna().sum()),
            "best_finish": int(fin.min()) if len(fin) else None,
            "avg_finish": round(float(fin.mean()), 2) if len(fin) else None,
            "avg_grid": round(float(g.loc[g["grid"] > 0, "grid"].mean()), 2) if (g["grid"] > 0).any() else None,
            "positions_gained": int((classified["grid"] - classified["fin"]).sum()),
            "race_points": float(g["pts"].sum()),
            "first_round": int(g["Round"].min()),
            "last_round": int(g["Round"].max()),
            "full_season": int(len(g) == total_rounds),
        })
    df = pd.DataFrame(out)
    for c in ["permanent_number", "age_at_season_start", "championship_position", "best_finish"]:
        df[c] = pd.to_numeric(df[c], errors="coerce").round().astype("Int64")   # keep ints + NULL
    return df.sort_values(["championship_position", "driver_number"], na_position="last").reset_index(drop=True)


# --------------------------------------------------------------------------- main


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--season", type=int, default=2024)
    ap.add_argument("--cache", default=os.path.expanduser("~/.fastf1_cache"))
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    logging.getLogger("fastf1").setLevel(logging.WARNING)
    os.makedirs(args.cache, exist_ok=True)
    fastf1.Cache.enable_cache(args.cache)

    host = os.environ.get("CLICKHOUSE_HOST") or sys.exit("Set CLICKHOUSE_HOST and CLICKHOUSE_PASSWORD first.")
    secure = os.environ.get("CLICKHOUSE_SECURE", "true").lower() not in ("0", "false", "no")
    client = clickhouse_connect.get_client(
        host=host, port=int(os.environ.get("CLICKHOUSE_PORT", 8443 if secure else 8123)),
        username=os.environ.get("CLICKHOUSE_USER", "default"),
        password=os.environ.get("CLICKHOUSE_PASSWORD", ""), secure=secure)

    res = fetch_race_results(args.season)
    bio, standings = fetch_jolpica(args.season)
    df = build(args.season, res, bio, standings)

    client.command(f"CREATE DATABASE IF NOT EXISTS {DB}")
    client.command(DDL)
    client.command(f"DELETE FROM {DB}.driver WHERE season = {args.season}")   # clean refresh
    cols = [df[c].astype(object).where(df[c].notna(), None).tolist() for c in df.columns]
    client.insert(f"{DB}.driver", cols, column_names=list(df.columns), column_oriented=True)

    print(df[["championship_position", "driver_number", "driver", "driver_full", "team",
              "championship_points", "wins", "podiums"]].to_string(index=False))
    print(f"\nLoaded {len(df)} drivers into {DB}.driver for {args.season}")


if __name__ == "__main__":
    main()
