# postgres-table-partitioning

Loads the same 3 million events into a plain Postgres table and a table range-partitioned by month, then
measures what partitioning actually changes: query plans, buffers read, planning time, removing old data, and
the traps that come with it (filters that defeat pruning, the default partition).

## Setup

- `events_plain`: an ordinary table with primary key `event_id`.
- `events_part`: `PARTITION BY RANGE (created_at)`, with 24 monthly partitions (2024-01 to 2025-12) plus a
  `DEFAULT` partition. The primary key has to include the partition key: `(event_id, created_at)`.
- `ensure_month_partitions(from, to)`: a PL/pgSQL function that creates any missing monthly partitions and
  is safe to rerun. In production it would run from a scheduler a few months ahead.
- Both tables get an index on `(account_id, created_at)` and are vacuumed and analyzed before measuring.

## Results (`python -m partlab`, Postgres 16, warm cache, median of 5 runs)

| Query | Table | Exec ms | Plan ms | Buffers | Partitions |
|---|---|---|---|---|---|
| one month, aggregate | plain (no time index) | 100.5 | 0.107 | 23,272 | – |
| one month, aggregate | plain + `created_at` index | 29.7 | 0.104 | 1,461 | – |
| one month, aggregate | partitioned | 21.4 | 0.095 | 995 | 1 |
| one month, filter wrapped in `date_trunc` | partitioned | 234.3 | 0.379 | 23,737 | **25** |
| one account, one month | plain | 0.010 | 0.017 | 5 | – |
| one account, one month | partitioned | 0.011 | 0.029 | 5 | 1 |
| one account, all time | plain | 0.034 | 0.013 | 64 | – |
| one account, all time | partitioned | 0.137 | 0.162 | 132 | 25 |

Removing the oldest month (127,223 rows):

| | Time | Size afterwards |
|---|---|---|
| `DELETE` on the plain table | 0.28 s | 336.3 MB, unchanged |
| then `VACUUM` | 0.19 s | still 336.3 MB: the space can be reused, but isn't returned |
| `DETACH` + `DROP` of the partition | **0.012 s** | 364.3 → 348.8 MB, freed immediately |

## What this shows

- **Pruning works, but a normal index gets most of the way there.** The partitioned table reads one month
  with 995 buffers instead of 23,272. But the fair comparison is a plain table with its own index on
  `created_at`, and that brings the plain table to 1,461 buffers and a similar run time. Across runs, the two
  were within a few milliseconds of each other (roughly 17–30 ms). Partitioning is not mainly a read-speed
  feature.
- **Its real win is lifecycle.** Dropping a month is a metadata change (12 ms) that frees disk right away. A
  `DELETE` writes dead rows, needs a `VACUUM`, and the table keeps its size.
- **Wrap the partition key and pruning stops.** `date_trunc('month', created_at) = '2025-03-01'` asks for
  the same month, but the planner can't map a function result to ranges. So it scans all 25 partitions, and
  is slower than the plain table because there's more to plan and open.
- **Queries without the partition key pay a tax.** An all-time lookup for one account touches 25 indexes:
  12× the planning time and about 4× the execution time of the plain table. It's microseconds here, but
  it grows with the number of partitions.
- **Pruning also happens at run time.** A generic prepared plan doesn't know the month when it's planned,
  yet `EXPLAIN EXECUTE` shows `Subplans Removed: 24`.
- **The default partition is a trap.** Two rows for January 2026 arrived before that month's partition
  existed, so they landed in `DEFAULT`. Creating the partition then fails with: *updated partition constraint
  for default partition "events_part_default" would be violated by some row*. The fix (in `lab.py`) runs in
  one transaction: copy the stray rows out, delete them from default, create the partition, and insert them
  back. Creating partitions ahead of time avoids the problem.

An early version of the generator placed its last row at exactly `2026-01-01 00:00`, which quietly landed in
the default partition. That's a small, real example of why the default partition is worth monitoring.

## Run

```bash
pip install -r requirements.txt
export DATABASE_URL=postgresql://postgres@localhost:5432/postgres
PYTHONPATH=src python -m partlab            # about 30 s; recreates the two tables
pytest -q                                   # skips when no database is reachable
```

CI starts a `postgres:16` service, so the tests run against a real database.
