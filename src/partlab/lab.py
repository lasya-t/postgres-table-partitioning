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
               timestamptz '2024-01-01 00:00+00' + ((g - 1)::float / {rows}) * interval '731 days'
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
    # fair baseline: the plain table with its own index on the time column
    con.execute("CREATE INDEX plain_created_at ON events_plain (created_at)")
    con.execute("ANALYZE events_plain")
    try:
        r = timed(con, QUERIES["one month, aggregate"].format(t="events_plain"))
        rows.append({"query": "one month, aggregate", "table": "plain+created_at index",
                     **{k: v for k, v in r.items() if k != "plan"},
                     "index_mb": size_mb(con, "plain_created_at")})
    finally:
        con.execute("DROP INDEX plain_created_at")
    return rows


def size_mb(con, table: str) -> float:
    return round(con.execute("SELECT pg_total_relation_size(%s) / 1048576.0", (table,)).fetchone()[0], 1)


def table_size_mb(con, table: str) -> float:
    """Partitioned tables have no storage of their own, so add up their partitions."""
    return round(float(con.execute("""
        SELECT coalesce(sum(pg_total_relation_size(relid)), pg_total_relation_size(%s)) / 1048576.0
        FROM pg_partition_tree(%s) WHERE isleaf""", (table, table)).fetchone()[0]), 1)


def retention(con, month: str = "2024-01") -> dict:
    """Remove the oldest month: DELETE on the plain table vs DETACH + DROP on the partitioned one."""
    start = f"{month}-01"
    out = {"plain_size_before_mb": table_size_mb(con, "events_plain"),
           "part_size_before_mb": table_size_mb(con, "events_part")}
    t = time.perf_counter()
    n = con.execute("DELETE FROM events_plain WHERE created_at >= %s AND created_at < %s::date + interval '1 month'",
                    (start, start)).rowcount
    out["delete_rows"] = n
    out["delete_s"] = round(time.perf_counter() - t, 3)
    out["plain_size_after_delete_mb"] = table_size_mb(con, "events_plain")  # dead rows still take space
    t = time.perf_counter()
    con.execute("VACUUM events_plain")
    out["vacuum_s"] = round(time.perf_counter() - t, 3)
    out["plain_size_after_vacuum_mb"] = table_size_mb(con, "events_plain")
    name = f"events_part_{month.replace('-', '_')}"
    t = time.perf_counter()
    con.execute(f"ALTER TABLE events_part DETACH PARTITION {name}")
    con.execute(f"DROP TABLE {name}")
    out["detach_drop_s"] = round(time.perf_counter() - t, 3)
    out["part_size_after_mb"] = table_size_mb(con, "events_part")
    return out


def default_partition_trap(con) -> dict:
    """Rows for a month with no partition land in DEFAULT; creating that month later then fails."""
    con.execute("""INSERT INTO events_part VALUES (99000001, 1, 'topup', 10, '2026-01-15'),
                                                  (99000002, 2, 'call', 3, '2026-01-20')""")
    in_default = con.execute("SELECT count(*) FROM events_part_default").fetchone()[0]
    try:
        con.execute("SELECT ensure_month_partitions('2026-01-01', '2026-02-01')")
        error = None
    except psycopg.Error as e:
        error = e.diag.message_primary
    # the fix: move the stray rows out, create the partition, put them back, all in one transaction
    with con.transaction():
        con.execute("CREATE TEMP TABLE stray ON COMMIT DROP AS SELECT * FROM events_part_default "
                    "WHERE created_at >= '2026-01-01' AND created_at < '2026-02-01'")
        con.execute("DELETE FROM events_part_default WHERE created_at >= '2026-01-01' AND created_at < '2026-02-01'")
        con.execute("SELECT ensure_month_partitions('2026-01-01', '2026-02-01')")
        con.execute("INSERT INTO events_part SELECT * FROM stray")
    after = con.execute("SELECT count(*) FROM events_part_2026_01").fetchone()[0]
    return {"rows_in_default": in_default, "create_error": error, "rows_in_new_partition_after_fix": after}


def runtime_pruning(con) -> dict:
    """With a generic prepared plan the month is unknown at plan time, so pruning happens at execution."""
    con.execute("SET plan_cache_mode = force_generic_plan")
    con.execute("PREPARE month_count(timestamptz, timestamptz) AS "
                "SELECT count(*) FROM events_part WHERE created_at >= $1 AND created_at < $2")
    try:
        r = explain(con, "EXECUTE month_count('2025-03-01', '2025-04-01')")
    finally:
        con.execute("DEALLOCATE month_count")
        con.execute("RESET plan_cache_mode")
    return {k: r[k] for k in ("partitions_scanned", "subplans_removed", "ms")}
