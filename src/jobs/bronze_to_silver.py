import sys

from pyspark.sql import SparkSession

from src.transforms.cleaning import TXN_SCHEMA, run_bronze_to_silver


def main(bronze_path="data/bronze/transactions", silver_path="data/silver/transactions", quarantine_path="data/quarantine/transactions"):
    spark = (
        SparkSession.builder.appName("paypulse-bronze-to-silver")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )
    raw_df = spark.read.schema(TXN_SCHEMA).json(bronze_path)
    silver_df, quarantine_df = run_bronze_to_silver(raw_df)

    silver_df.coalesce(2).write.mode("overwrite").partitionBy("txn_date").parquet(silver_path)
    quarantine_df.coalesce(1).write.mode("overwrite").parquet(quarantine_path)

    print(f"Bronze->Silver complete | Valid: {silver_df.count():,} | Quarantined: {quarantine_df.count():,}")
    spark.stop()


if __name__ == "__main__":
    main(*sys.argv[1:4])
