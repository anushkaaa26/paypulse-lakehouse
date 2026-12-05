from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType
from pyspark.sql.window import Window

TXN_SCHEMA = StructType([
    StructField("txn_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("merchant_id", StringType(), True),
    StructField("customer_phone", StringType(), True),
    StructField("upi_vpa", StringType(), True),
    StructField("card_last4", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("currency", StringType(), True),
    StructField("decision", StringType(), True),
    StructField("reason_code", StringType(), True),
    StructField("event_ts", StringType(), True),
    StructField("txn_date", StringType(), True),
])


def split_valid_and_quarantine(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    tagged = df.withColumn(
        "rejection_reason",
        F.when(F.col("txn_id").isNull(), F.lit("NULL_TXN_ID"))
        .when(F.col("amount").isNull() | (F.col("amount") <= 0), F.lit("INVALID_AMOUNT"))
        .when(F.col("currency") != "INR", F.lit("INVALID_CURRENCY"))
        .when(F.col("merchant_id").isNull(), F.lit("NULL_MERCHANT_ID"))
        .otherwise(F.lit(None)),
    )
    valid_df = tagged.filter(F.col("rejection_reason").isNull()).drop("rejection_reason")
    quarantine_df = tagged.filter(F.col("rejection_reason").isNotNull())
    return valid_df, quarantine_df


def deduplicate_transactions(df: DataFrame) -> DataFrame:
    window_spec = Window.partitionBy("txn_id").orderBy(F.col("event_ts").desc())
    return df.withColumn("_rn", F.row_number().over(window_spec)).filter(F.col("_rn") == 1).drop("_rn")


def mask_pii(df: DataFrame, salt: str = "paypulse_prod_salt") -> DataFrame:
    return (
        df.withColumn("phone_hash", F.sha2(F.concat(F.col("customer_phone"), F.lit(salt)), 256))
        .withColumn("upi_vpa_hash", F.sha2(F.concat(F.col("upi_vpa"), F.lit(salt)), 256))
        .withColumn("card_hash", F.sha2(F.concat(F.col("card_last4"), F.lit(salt)), 256))
        .drop("customer_phone", "upi_vpa", "card_last4")
    )


def run_bronze_to_silver(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    valid_df, quarantine_df = split_valid_and_quarantine(df)
    deduped_df = deduplicate_transactions(valid_df)
    silver_df = mask_pii(deduped_df)
    return silver_df, quarantine_df
