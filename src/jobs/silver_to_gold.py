import time
from datetime import UTC, datetime

from pyspark.sql import SparkSession

from src.transforms.fraud_features import (
    compute_fraud_velocity,
    compute_salted_merchant_gmv,
    enrich_with_merchants,
)
from src.transforms.scd2 import apply_scd2


def main():
    start = time.time()
    spark = (
        SparkSession.builder.appName("paypulse-silver-to-gold")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )

    silver_txns = spark.read.parquet("data/silver/transactions")
    customers_raw = spark.read.option("header", True).csv("data/bronze/customers/customers.csv")
    merchants_raw = spark.read.option("header", True).csv("data/bronze/merchants/merchants.csv")

    dim_customer = apply_scd2(None, customers_raw, run_date="2026-12-05")
    fraud_txns = compute_fraud_velocity(silver_txns)
    fact_txns = enrich_with_merchants(fraud_txns, merchants_raw)
    merchant_gmv = compute_salted_merchant_gmv(fact_txns)

    dim_customer.coalesce(1).write.mode("overwrite").parquet("data/gold/dim_customer")
    merchants_raw.coalesce(1).write.mode("overwrite").parquet("data/gold/dim_merchant")
    fact_txns.coalesce(2).write.mode("overwrite").partitionBy("txn_date").parquet("data/gold/fact_transactions")
    merchant_gmv.coalesce(1).write.mode("overwrite").parquet("data/gold/agg_merchant_gmv")

    duration = round(time.time() - start, 2)
    audit_row = [(
        f"run_{int(start)}", "silver_to_gold", silver_txns.count(), fact_txns.count(),
        duration, "SUCCESS", datetime.now(UTC).isoformat()
    )]
    audit_df = spark.createDataFrame(
        audit_row, ["run_id", "job_name", "rows_read", "rows_written", "duration_sec", "status", "run_timestamp"]
    )
    audit_df.write.mode("append").parquet("data/gold/pipeline_audit_log")

    print(f"Silver->Gold complete in {duration}s | Fact rows: {fact_txns.count():,}")
    spark.stop()


if __name__ == "__main__":
    main()
