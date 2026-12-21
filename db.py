#!/usr/bin/env python3
"""
db.py - one connection layer for ClickHouse and PostgreSQL.

Every script calls `connect()` and gets an object with the same methods the scripts already used on
the ClickHouse client:  command(sql), query(sql).result_rows, query_df(sql), insert(table, rows,
column_names=...), insert_df(table, df).  DB_TYPE in the environment picks the database:

  DB_TYPE=clickhouse (default)  CLICKHOUSE_HOST, CLICKHOUSE_PORT, CLICKHOUSE_USER, CLICKHOUSE_PASSWORD,
                                CLICKHOUSE_SECURE, CLICKHOUSE_DB (default f1)
  DB_TYPE=postgres              PGHOST, PGPORT, PGDATABASE, PGUSER, PGPASSWORD, PGSSLMODE (libpq names),
                                F1_SCHEMA (default f1): all tables and views go in this schema

On PostgreSQL the ClickHouse CREATE TABLE statements are translated automatically (types, engines ->
primary keys / indexes), and inserts into tables with a primary key are upserts, which is how
ClickHouse's ReplacingMergeTree tables behave. Views are written per database in each script.

Also a small CLI used by install.sh and load.sh:
  python db.py check       test the connection
  python db.py seasons     seasons with at least one race loaded
  python db.py status      load status and table sizes
"""
from __future__ import annotations

import datetime as dt
import io
import os
import re
import sys

import numpy as np
import pandas as pd

KIND = os.environ.get("DB_TYPE", "clickhouse").strip().lower()
if KIND in ("postgresql", "pg", "pgsql"):
    KIND = "postgres"
if KIND not in ("clickhouse", "postgres"):
    sys.exit(f"DB_TYPE must be clickhouse or postgres, not {KIND!r}")

DB = os.environ.get("F1_SCHEMA", "f1") if KIND == "postgres" else os.environ.get("CLICKHOUSE_DB", "f1")
FINAL = "FINAL" if KIND == "clickhouse" else ""     # ClickHouse dedup keyword; Postgres tables are already unique


def connect():
    return ClickHouse() if KIND == "clickhouse" else Postgres()


# --------------------------------------------------------------------------- ClickHouse


class ClickHouse:
    kind = "clickhouse"

    def __init__(self):
        import clickhouse_connect
        host = os.environ.get("CLICKHOUSE_HOST") or sys.exit("Set CLICKHOUSE_HOST (run ./install.sh --configure)")
        secure = os.environ.get("CLICKHOUSE_SECURE", "true").lower() not in ("0", "false", "no")
        self.client = clickhouse_connect.get_client(
            host=host, port=int(os.environ.get("CLICKHOUSE_PORT", 8443 if secure else 8123)),
            username=os.environ.get("CLICKHOUSE_USER", "default"),
            password=os.environ.get("CLICKHOUSE_PASSWORD", ""), secure=secure)

    def __getattr__(self, name):                      # command, query, query_df, insert, insert_df ...
        return getattr(self.client, name)

    def describe(self):
        return f"ClickHouse {self.client.server_version}"

    def table_sizes(self):
        return self.client.query(f"""
            SELECT table, sum(rows), sum(bytes_on_disk) FROM system.parts
            WHERE database = '{DB}' AND active GROUP BY table ORDER BY sum(rows) DESC""").result_rows


# --------------------------------------------------------------------------- PostgreSQL

TYPE_MAP = [                                           # applied in order to a ClickHouse column list
    (r"LowCardinality\(Nullable\(String\)\)", "text"),
    (r"LowCardinality\(String\)", "text"),
    (r"Nullable\(((?:[^()]|\([^()]*\))+)\)", r"\1"),
    (r"DEFAULT fromUnixTimestamp64Milli\((\w+),\s*'UTC'\)",
     r"GENERATED ALWAYS AS (to_timestamp(\1 / 1000.0)) STORED"),
    (r"DEFAULT now64\(3\)", "DEFAULT now()"),
    (r"DateTime64\(3,\s*'UTC'\)", "timestamptz"),
    (r"\bDateTime\b", "timestamptz"),
    (r"\bDate\b", "date"),
    (r"Array\(String\)", "text[]"),
    (r"\b(UInt64|Int64|UInt32)\b", "bigint"),
    (r"\b(UInt16|Int32)\b", "integer"),
    (r"\b(UInt8|Int16)\b", "smallint"),
    (r"\bFloat32\b", "real"),
    (r"\bFloat64\b", "double precision"),
    (r"\bString\b", "text"),
]

CREATE_TABLE = re.compile(
    r"CREATE TABLE IF NOT EXISTS\s+(?P<name>[\w.]+)\s*\((?P<cols>.*)\)\s*ENGINE\s*=\s*(?P<engine>\w+)"
    r"(?:\([^)]*\))?(?P<rest>.*)$", re.S)


def pg_create_table(sql: str) -> list[str]:
    """Translate one ClickHouse CREATE TABLE into PostgreSQL statements."""
    m = CREATE_TABLE.match(sql.strip())
    if not m:
        raise ValueError(f"can't translate to PostgreSQL:\n{sql}")
    name, cols, engine, rest = m["name"], m["cols"], m["engine"], m["rest"]
    for pat, rep in TYPE_MAP:
        cols = re.sub(pat, rep, cols)
    order = re.search(r"ORDER BY\s*(?:\(([^)]*)\)|(\w+))", rest)
    keys = [k.strip() for k in (order[1] or order[2]).split(",")] if order else []
    table = name.split(".")[-1]
    if engine == "ReplacingMergeTree" and keys:       # one row per key, latest insert wins (see insert)
        return [f"CREATE TABLE IF NOT EXISTS {name} ({cols}\n, PRIMARY KEY ({', '.join(keys)}))"]
    out = [f"CREATE TABLE IF NOT EXISTS {name} ({cols}\n)"]
    if keys:
        out.append(f"CREATE INDEX IF NOT EXISTS {table}_key_idx ON {name} ({', '.join(keys)})")
    return out


def _py(v):
    """numpy/pandas scalar -> plain Python value for psycopg."""
    if v is None:
        return None
    if isinstance(v, (bool, np.bool_)):
        return int(v)                                  # the schema stores flags as smallint
    if isinstance(v, np.generic):
        return v.item()
    if isinstance(v, pd.Timestamp):
        return v.to_pydatetime()
    if isinstance(v, float) and v != v:                # NaN
        return None
    try:
        if pd.isna(v):
            return None
    except (TypeError, ValueError):                    # lists / arrays
        pass
    return v


class _Result:
    def __init__(self, rows):
        self.result_rows = rows


class Postgres:
    kind = "postgres"

    def __init__(self):
        import psycopg
        if not os.environ.get("PGHOST"):
            sys.exit("Set PGHOST (run ./install.sh --configure)")
        self.conn = psycopg.connect(autocommit=True)   # libpq reads PGHOST, PGPORT, PGUSER, ...
        self._keys: dict[str, list[str]] = {}

    def describe(self):
        return self.query("SELECT version()").result_rows[0][0].split(" on ")[0]

    # -- statements
    def command(self, sql: str, **_):
        s = sql.strip()
        up = s.upper()
        if up.startswith("CREATE DATABASE IF NOT EXISTS"):
            stmts = [f"CREATE SCHEMA IF NOT EXISTS {s.split()[-1]}"]
        elif up.startswith("CREATE TABLE") and "ENGINE" in up:
            stmts = pg_create_table(s)
        elif up.startswith("CREATE MATERIALIZED VIEW"):
            return                                     # Postgres uses a plain view instead (see scripts)
        elif up.startswith("TRUNCATE TABLE IF EXISTS"):
            name = s.split()[-1]
            if self.query(f"SELECT to_regclass('{name}')").result_rows[0][0] is None:
                return
            stmts = [f"TRUNCATE TABLE {name}"]
        else:
            stmts = [s]
        with self.conn.cursor() as cur:
            for st in stmts:
                cur.execute(st)

    def query(self, sql: str, **_):
        with self.conn.cursor() as cur:
            cur.execute(sql)
            return _Result(cur.fetchall() if cur.description else [])

    def query_df(self, sql: str, **_):
        with self.conn.cursor() as cur:
            cur.execute(sql)
            cols = [d.name for d in cur.description]
            return pd.DataFrame(cur.fetchall(), columns=cols)

    # -- inserts
    def primary_key(self, table: str) -> list[str]:
        if table not in self._keys:
            self._keys[table] = [r[0] for r in self.query(f"""
                SELECT a.attname FROM pg_index i
                JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey)
                WHERE i.indrelid = '{table}'::regclass AND i.indisprimary
                ORDER BY array_position(i.indkey, a.attnum)""").result_rows]
        return self._keys[table]

    def insert(self, table: str, data, column_names, column_oriented: bool = False, **_):
        rows = list(zip(*data)) if column_oriented else data
        if not rows:
            return
        cols = ", ".join(column_names)
        keys = self.primary_key(table)
        with self.conn.transaction(), self.conn.cursor() as cur:
            target = table
            if keys:                                   # upsert: COPY into a temp table, then merge
                target = "_f1_stage"
                cur.execute(f"CREATE TEMP TABLE {target} ON COMMIT DROP AS "
                            f"SELECT {cols} FROM {table} WITH NO DATA")
                cur.execute(f"ALTER TABLE {target} ADD COLUMN _seq bigserial")
            with cur.copy(f"COPY {target} ({cols}) FROM STDIN") as cp:
                for r in rows:
                    cp.write_row([_py(v) for v in r])
            if keys:
                k = ", ".join(keys)
                upd = ", ".join(f"{c} = EXCLUDED.{c}" for c in column_names if c not in keys)
                cur.execute(f"""
                    INSERT INTO {table} ({cols})
                    SELECT DISTINCT ON ({k}) {cols} FROM {target} ORDER BY {k}, _seq DESC
                    ON CONFLICT ({k}) DO {'UPDATE SET ' + upd if upd else 'NOTHING'}""")

    def insert_df(self, table: str, df: pd.DataFrame, **_):
        if df is None or df.empty:
            return
        cols = [df[c].astype(object).where(df[c].notna(), None).tolist() for c in df.columns]
        self.insert(table, cols, column_names=list(df.columns), column_oriented=True)

    def table_sizes(self):
        """(table, rows, bytes): exact counts for small tables, planner estimates for big ones."""
        out = []
        for name, est, size in self.query(f"""
                SELECT c.relname, c.reltuples::bigint, pg_total_relation_size(c.oid)
                FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = '{DB}' AND c.relkind = 'r'
                ORDER BY pg_total_relation_size(c.oid) DESC""").result_rows:
            if est < 0 or size < 100 * 1024 ** 2:
                est = self.query(f"SELECT count(*) FROM {DB}.{name}").result_rows[0][0]
            out.append((name, est, size))
        return out


# --------------------------------------------------------------------------- CLI


def human(n: float) -> str:
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if abs(n) < 1024 or unit == "TB":
            return f"{n:.0f} {unit}" if unit == "B" else f"{n:.1f} {unit}"
        n /= 1024


def _exists(db, table: str) -> bool:
    if db.kind == "postgres":
        return db.query(f"SELECT to_regclass('{DB}.{table}')").result_rows[0][0] is not None
    return bool(db.query(f"EXISTS TABLE {DB}.{table}").result_rows[0][0])


def main():
    cmd = sys.argv[1] if len(sys.argv) > 1 else ""
    try:
        db = connect()
    except Exception as e:
        sys.exit(f"    connection failed: {e}")
    if cmd == "check":
        print(f"    connected: {db.describe()}")
    elif cmd == "seasons":
        if _exists(db, "sessions"):
            print(" ".join(str(r[0]) for r in db.query(
                f"SELECT DISTINCT year FROM {DB}.sessions {FINAL} WHERE session_name = 'Race' "
                f"ORDER BY year").result_rows))
    elif cmd == "status":
        if not _exists(db, "load_log"):
            print("Nothing loaded yet. Try: ./load.sh quick")
            return
        print(f"{db.describe()}, {'schema' if db.kind == 'postgres' else 'database'} {DB}\n")
        print("Sessions by load status:")
        for s, n in db.query(f"SELECT status, count(*) FROM {DB}.load_log {FINAL} "
                             f"GROUP BY status ORDER BY status").result_rows:
            print(f"  {s:<10} {n}")
        print("\nTables:")
        total = 0
        for t, rows, size in db.table_sizes():
            total += size
            print(f"  {t:<28} {rows:>14,} rows  {human(size):>10}")
        print(f"  {'total':<28} {'':>14}       {human(total):>10}")
        failed = db.query(f"SELECT session_id, detail FROM {DB}.load_log {FINAL} "
                          f"WHERE status = 'failed' LIMIT 10").result_rows
        if failed:
            print("\nFailed sessions (re-run the same load to retry):")
            for sid, d in failed:
                print(f"  {sid}  {d[:120]}")
    else:
        sys.exit(__doc__)


if __name__ == "__main__":
    main()
