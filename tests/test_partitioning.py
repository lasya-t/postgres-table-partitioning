import os

import psycopg
import pytest

from partlab.lab import compare_queries, connect, default_partition_trap, retention, runtime_pruning, setup

DSN = os.getenv("DATABASE_URL", "postgresql://postgres@localhost:5432/postgres")


def _db_up():
    try:
        psycopg.connect(DSN, connect_timeout=2).close()
        return True
    except psycopg.Error:
        return False


pytestmark = pytest.mark.skipif(not _db_up(), reason="needs a Postgres at DATABASE_URL")


@pytest.fixture
def con():
    c = connect(DSN)
    setup(c, rows=60_000)
    yield c
    c.close()


def test_every_row_lands_in_a_month_partition(con):
    assert con.execute("SELECT count(*) FROM events_part_default").fetchone()[0] == 0
    assert con.execute("SELECT count(*) FROM events_part").fetchone()[0] == 60_000
    months = con.execute("SELECT count(*) FROM pg_partition_tree('events_part') WHERE isleaf").fetchone()[0]
    assert months == 25  # 24 months + default


def test_partition_function_is_idempotent(con):
    assert con.execute("SELECT ensure_month_partitions('2024-01-01', '2026-01-01')").fetchone()[0] == 0


def test_month_filter_prunes_but_wrapped_filter_does_not(con):
    res = {(r["query"], r["table"]): r for r in compare_queries(con)}
    assert res[("one month, aggregate", "events_part")]["partitions_scanned"] == 1
    assert res[("one month, wrapped in date_trunc", "events_part")]["partitions_scanned"] == 25
    assert res[("one month, aggregate", "events_part")]["buffers"] < res[("one month, aggregate", "events_plain")]["buffers"]
    assert ("one month, aggregate", "plain+created_at index") in res


def test_generic_plan_prunes_at_runtime(con):
    r = runtime_pruning(con)
    assert r["partitions_scanned"] == 1 and r["subplans_removed"] == 24


def test_default_partition_blocks_new_month_until_rows_move(con):
    r = default_partition_trap(con)
    assert r["rows_in_default"] == 2 and "default partition" in r["create_error"]
    assert r["rows_in_new_partition_after_fix"] == 2


def test_dropping_a_partition_frees_space_and_delete_does_not(con):
    r = retention(con)
    assert r["plain_size_after_vacuum_mb"] == r["plain_size_before_mb"]
    assert r["part_size_after_mb"] < r["part_size_before_mb"]
