import os
import time
from datetime import datetime, timedelta
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from simulator.generate_txns import (
    generate_customers,
    generate_merchants,
    generate_transactions,
)
from src.transforms.cleaning import TXN_SCHEMA, run_bronze_to_silver


def dir_size_mb(path: str) -> float:
    total = sum(p.stat().st_size for p in Path(path).rglob("*") if p.is_file() and not p.name.startswith("."))
    return total / (1024 * 1024)


def run_benchmark() -> None:
    bench_root = "data/benchmark"
    json_dir = f"{bench_root}/raw_json"
    parquet_unpart = f"{bench_root}/parquet_unpartitioned"
    parquet_part = f"{bench_root}/parquet_partitioned"

    c_ids = generate_customers(f"{bench_root}/customers.csv")
    m_ids = generate_merchants(f"{bench_root}/merchants.csv")

    start_date = datetime(2026, 12, 1)
    for day_offset in range(7):
        day_str = (start_date + timedelta(days=day_offset)).strftime("%Y-%m-%d")
        out_file = f"{json_dir}/txns_{day_str}.json"
        if not os.path.exists(out_file):
            generate_transactions(out_file, c_ids, m_ids)
            with open(out_file) as f:
                content = f.read().replace("2026-12-05", day_str)
            with open(out_file, "w") as f:
                f.write(content)

    spark = (
        SparkSession.builder.appName("paypulse-benchmark")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    raw_df = spark.read.schema(TXN_SCHEMA).json(json_dir)
    silver_df, _ = run_bronze_to_silver(raw_df)
    silver_df.cache()
    total_rows = silver_df.count()

    silver_df.coalesce(2).write.mode("overwrite").parquet(parquet_unpart)
    silver_df.coalesce(2).write.mode("overwrite").partitionBy("txn_date").parquet(parquet_part)

    target_date = "2026-12-05"

    def timed_query(reader_fn):
        t0 = time.perf_counter()
        res = (
            reader_fn()
            .filter((F.col("txn_date") == target_date) & (F.col("decision") == "APPROVE"))
            .groupBy("merchant_id")
            .agg(F.count("txn_id").alias("txns"), F.round(F.sum("amount"), 2).alias("gmv"))
            .orderBy(F.col("gmv").desc())
            .limit(10)
            .collect()
        )
        return round(time.perf_counter() - t0, 3), len(res)

    json_time, _ = timed_query(lambda: spark.read.schema(TXN_SCHEMA).json(json_dir))
    unpart_time, _ = timed_query(lambda: spark.read.parquet(parquet_unpart))
    part_time, _ = timed_query(lambda: spark.read.parquet(parquet_part))

    json_mb = dir_size_mb(json_dir)
    unpart_mb = dir_size_mb(parquet_unpart)
    part_mb = dir_size_mb(f"{parquet_part}/txn_date={target_date}")

    scan_reduction = (1 - (part_mb / json_mb)) * 100
    speedup = json_time / max(part_time, 0.001)

    day_df = silver_df.filter(F.col("txn_date") == target_date)
    count_before = spark.read.parquet(parquet_part).count()
    day_df.coalesce(1).write.mode("overwrite").partitionBy("txn_date").parquet(parquet_part)
    count_after = spark.read.parquet(parquet_part).count()
    assert count_before == count_after, "Idempotency check failed!"

    print(f"\n=== PAYPULSE 7-DAY BENCHMARK ({total_rows:,} cleaned rows) ===")
    print("| Storage Layout | Data Scanned (MB) | Query Time (s) | Reduction vs JSON | Projected Athena Cost (1000 q/mo @ $5/TB) |")
    print("| :--- | :---: | :---: | :---: | :---: |")
    for name, mb, secs in [
        ("Raw JSON (Bronze)", json_mb, json_time),
        ("Unpartitioned Parquet", unpart_mb, unpart_time),
        ("Date-Partitioned Parquet (Gold)", part_mb, part_time),
    ]:
        red = (1 - (mb / json_mb)) * 100
        cost = (mb / (1024 * 1024)) * 5.0 * 1000
        print(f"| {name} | {mb:.2f} MB | {secs:.3f} s | -{red:.1f}% | ${cost:.4f} |")

    print(f"\nHeadline Metric: Reduced data scanned by {scan_reduction:.1f}% and query latency by {speedup:.1f}x.")
    print(f"Idempotency Verified: Row count before re-run ({count_before:,}) == after re-run ({count_after:,}).\n")
    spark.stop()


if __name__ == "__main__":
    run_benchmark()
