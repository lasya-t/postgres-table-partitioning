"""python -m partlab [--rows 3000000]   (uses DATABASE_URL)"""
import argparse

from partlab.lab import compare_queries, connect, default_partition_trap, retention, runtime_pruning, setup


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--rows", type=int, default=3_000_000)
    args = ap.parse_args()
    con = connect()
    print("== load", setup(con, args.rows))
    print(f"\n== queries (median of 5, warm cache)\n{'query':34s} {'table':23s} {'exec ms':>9s} "
          f"{'plan ms':>8s} {'buffers':>8s} {'partitions':>10s}")
    for r in compare_queries(con):
        print(f"{r['query']:34s} {r['table']:23s} {r['ms']:9.3f} {r['planning_ms']:8.3f} {r['buffers']:8d} "
              f"{r['partitions_scanned'] if r['table'] == 'events_part' else '-':>10}")
    print("\n== generic prepared plan (month unknown at plan time)", runtime_pruning(con))
    print("\n== default partition trap", default_partition_trap(con))
    print("\n== drop the oldest month", retention(con))


if __name__ == "__main__":
    main()
