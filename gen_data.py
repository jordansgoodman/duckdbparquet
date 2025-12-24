import argparse
import os
import time
from concurrent.futures import ProcessPoolExecutor

import duckdb

DATE_START = "2020-01-01"
DATE_END = "2025-01-01"


def resolve_output_dir() -> str:
    base = os.getcwd()
    path = os.path.join(base, "volumes", "data")
    os.makedirs(path, exist_ok=True)
    return path


def build_output_path(output_dir: str, rows: int, shard_id: int) -> str:
    return os.path.join(output_dir, f"synthetic_{rows}_rows_part_{shard_id}.parquet")


def write_parquet_shard(shard_id: int, rows: int) -> str:
    output_dir = resolve_output_dir()
    output_path = build_output_path(output_dir, rows, shard_id)

    con = duckdb.connect(database=":memory:")

    sql = f"""
        COPY (
            SELECT
                g.row_id,
                uuid()::VARCHAR AS txn_key,
                DATE '{DATE_START}'
                    + CAST(
                        random() * date_diff('day', DATE '{DATE_START}', DATE '{DATE_END}')
                      AS INTEGER
                      ) AS event_date,
                round(random() * 100, 2) AS metric_value,
                substr(
                    'abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789',
                    1,
                    CAST(1 + random() * 25 AS INTEGER)
                ) AS random_text,
                CAST(random() * 1_000_000 AS INTEGER) AS random_int,
                random() < 0.5 AS flag,
                ['Option A', 'Option B', 'Option C', 'Option D'][
                    CAST(1 + random() * 3 AS INTEGER)
                ] AS category,
                round(random() * 10000 - 5000, 2) AS balance,
                CAST(now() - INTERVAL (random() * 365) DAY AS TIMESTAMP) AS created_ts
            FROM generate_series(1, {rows}) AS g(row_id)
        )
        TO '{output_path}'
        (
            FORMAT PARQUET,
            COMPRESSION ZSTD,
            ROW_GROUP_SIZE 122880
        )
    """

    con.execute(sql)
    con.close()

    print(f"[shard {shard_id}] written -> {output_path}")
    return output_path


def shard_worker(args):
    shard_id, rows = args
    return write_parquet_shard(shard_id, rows)


def generate_dataset(shards: int, rows_per_shard: int, workers: int):
    print(
        f"Starting generation: {shards} shards × {rows_per_shard:,} rows "
        f"({workers} workers)"
    )

    start = time.time()

    tasks = [(i, rows_per_shard) for i in range(1, shards + 1)]

    with ProcessPoolExecutor(max_workers=workers) as pool:
        results = list(pool.map(shard_worker, tasks))

    elapsed = time.time() - start
    total_bytes = sum(os.path.getsize(p) for p in results)
    total_gb = total_bytes / (1024**3)

    print("\n" + "=" * 60)
    print(f"Shards written : {shards}")
    print(f"Total rows    : {shards * rows_per_shard:,}")
    print(f"Elapsed time  : {elapsed:.2f}s")
    print(f"Total size   : {total_gb:.2f} GB")
    print(f"Throughput   : {elapsed / total_gb:.2f} sec / GB")
    print("=" * 60)


def parse_args():
    parser = argparse.ArgumentParser(description="Synthetic Parquet generator")
    parser.add_argument("--num-files", type=int, default=5)
    parser.add_argument("--rows-per-file", type=int, default=50_000_000)
    parser.add_argument("--max-workers", type=int, default=8)
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    generate_dataset(
        shards=args.num_files,
        rows_per_shard=args.rows_per_file,
        workers=args.max_workers,
    )
