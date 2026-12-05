from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def compute_fraud_velocity(df: DataFrame) -> DataFrame:
    """Computes rolling 10-min count & 1-hour spend per customer."""
    with_epoch = df.withColumn("event_epoch", F.unix_timestamp(F.to_timestamp("event_ts")))

    win_10m = Window.partitionBy("customer_id").orderBy("event_epoch").rangeBetween(-600, 0)
    win_1h = Window.partitionBy("customer_id").orderBy("event_epoch").rangeBetween(-3600, 0)

    return (
        with_epoch.withColumn("txn_count_10m", F.count("txn_id").over(win_10m))
        .withColumn("txn_sum_1h", F.round(F.sum("amount").over(win_1h), 2))
        .withColumn("is_high_velocity_flag", (F.col("txn_count_10m") >= 5) | (F.col("txn_sum_1h") >= 50000.0))
        .drop("event_epoch")
    )


def enrich_with_merchants(txns_df: DataFrame, merchants_df: DataFrame) -> DataFrame:
    """Uses Broadcast Join for the small dim_merchant table to eliminate shuffle."""
    return txns_df.join(F.broadcast(merchants_df), on="merchant_id", how="left")


def compute_salted_merchant_gmv(df: DataFrame, num_salts: int = 10) -> DataFrame:
    """Fixes hot-merchant data skew using two-stage salted aggregation."""
    salted = df.withColumn("salt", (F.rand(seed=42) * num_salts).cast("int"))
    partial = salted.groupBy("merchant_id", "salt").agg(
        F.sum("amount").alias("partial_gmv"),
        F.count("txn_id").alias("partial_txns"),
    )
    return partial.groupBy("merchant_id").agg(
        F.round(F.sum("partial_gmv"), 2).alias("total_gmv"),
        F.sum("partial_txns").alias("total_txns"),
    )
