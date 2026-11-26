"""Load the same events into a plain and a partitioned table, then measure what partitioning changes."""
from __future__ import annotations

import os
import re
import statistics
import time
from pathlib import Path

import psycopg

SQL_DIR = Path(__file__).resolve().parents[2] / "sql"
DSN = os.getenv("DATABASE_URL", "postgresql://postgres@localhost:5432/postgres")


def connect(dsn: str = DSN) -> psycopg.Connection:
    return psycopg.connect(dsn, autocommit=True)


def setup(con, rows: int = 3_000_000) -> dict:
    for f in sorted(SQL_DIR.glob("*.sql")):
        con.execute(f.read_text())
    made = con.execute("SELECT ensure_month_partitions('2024-01-01', '2026-01-01')").fetchone()[0]
    t = time.perf_counter()
    # two years of events, evenly spread, with a few thousand accounts
    con.execute(f"""
        INSERT INTO events_plain
        SELECT g, (1 + (g::bigint * 7919) % 50000)::int,
               (ARRAY['topup','call','data','sms','refund'])[1 + g % 5],
               round(((g::bigint * 31) % 10000) / 100.0, 2),
               timestamptz '2024-01-01 00:00+00' + (g::float / {rows}) * interval '731 days'
        FROM generate_series(1, {rows}) g""")
    load_plain = time.perf_counter() - t
    t = time.perf_counter()
    con.execute("INSERT INTO events_part SELECT * FROM events_plain")
    load_part = time.perf_counter() - t
    for tbl in ("events_plain", "events_part"):
        con.execute(f"CREATE INDEX ON {tbl} (account_id, created_at)")
        con.execute(f"VACUUM ANALYZE {tbl}")
    return {"rows": rows, "partitions_created": made, "load_plain_s": round(load_plain, 2),
            "load_partitioned_s": round(load_part, 2)}


def explain(con, sql: str, params=None) -> dict:
    """Run EXPLAIN ANALYZE and pull out what we compare: time, buffers, partitions touched."""
    plan = "\n".join(r[0] for r in con.execute(f"EXPLAIN (ANALYZE, BUFFERS) {sql}", params).fetchall())
    ms = float(re.search(r"Execution Time: ([\d.]+) ms", plan).group(1))
    plan_ms = float(re.search(r"Planning Time: ([\d.]+) ms", plan).group(1))
    top = re.search(r"Buffers: ([^\n]+)", plan).group(1)  # the root node's line covers the whole query
    buffers = sum(int(x) for x in re.findall(r"(?:hit|read)=(\d+)", top))
    parts = set(re.findall(r"Scan on (events_part_(?:\d{4}_\d{2}|default))\b", plan))
    removed = sum(int(x) for x in re.findall(r"Subplans Removed: (\d+)", plan))
    return {"ms": ms, "planning_ms": plan_ms, "buffers": buffers, "partitions_scanned": len(parts),
            "subplans_removed": removed,
            "plan": plan}


def timed(con, sql: str, params=None, runs: int = 5) -> dict:
    explain(con, sql, params)  # warm the cache so both tables are compared hot
    results = [explain(con, sql, params) for _ in range(runs)]
    best = min(results, key=lambda r: r["ms"])
    best["ms"] = round(statistics.median(r["ms"] for r in results), 3)
    best["planning_ms"] = round(statistics.median(r["planning_ms"] for r in results), 3)
    return best


QUERIES = {
    "one month, aggregate": "SELECT event_type, sum(amount) FROM {t} "
                            "WHERE created_at >= '2025-03-01' AND created_at < '2025-04-01' GROUP BY 1",
    "one month, wrapped in date_trunc": "SELECT event_type, sum(amount) FROM {t} "
                                        "WHERE date_trunc('month', created_at AT TIME ZONE 'UTC') = '2025-03-01' "
                                        "GROUP BY 1",
    "one account, one month": "SELECT count(*), sum(amount) FROM {t} WHERE account_id = 4242 "
                              "AND created_at >= '2025-03-01' AND created_at < '2025-04-01'",
    "one account, all time": "SELECT count(*), sum(amount) FROM {t} WHERE account_id = 4242",
}


def compare_queries(con) -> list[dict]:
    rows = []
    for name, q in QUERIES.items():
        for tbl in ("events_plain", "events_part"):
            r = timed(con, q.format(t=tbl))
            rows.append({"query": name, "table": tbl, **{k: v for k, v in r.items() if k != "plan"}})
    return rows
