import os
import statistics
import time

import duckdb


def benchmark_local():
    """Benchmark local parquet files"""

    base_dir = os.getcwd()
    output_dir = os.path.join(base_dir, "volumes", "data")
    file_path = os.path.join(output_dir, "*.parquet")
    print("Querying parquet files...")

    print(f"File Path: {file_path}\n")

    cn_local = duckdb.connect(":memory:")

    cn_local.execute("PRAGMA enable_progress_bar=true;")
    cn_local.execute("PRAGMA progress_bar_time=1000;")

    sql = f"""
        select rand_dt, sum(rand_val), count(*)
        from read_parquet('{file_path}')
        group by 1
        order by 1 desc
        limit 30
    """

    start_time = time.time()
    result = cn_local.execute(sql).fetchall()
    elapsed_time = time.time() - start_time
    print(f"Elapsed time: {elapsed_time:.2f}s")
    print(result)
    cn_local.close()


if __name__ == "__main__":
    benchmark_local()
