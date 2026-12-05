from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def apply_scd2(existing_df: DataFrame | None, incoming_df: DataFrame, run_date: str) -> DataFrame:
    """Maintains SCD Type 2 history for dim_customer (tracks kyc_tier, city, risk_segment)."""
    staged = (
        incoming_df.withColumn("phone_hash", F.sha2(F.col("phone"), 256))
        .withColumn("effective_from", F.lit(run_date))
        .withColumn("effective_to", F.lit("9999-12-31"))
        .withColumn("is_current", F.lit(True))
        .select("customer_id", "phone_hash", "kyc_tier", "city", "risk_segment", "effective_from", "effective_to", "is_current")
    )

    if existing_df is None:
        return staged

    current = existing_df.filter(F.col("is_current") == True)
    historical = existing_df.filter(F.col("is_current") == False)

    joined = current.alias("c").join(staged.alias("s"), on="customer_id", how="full_outer")

    changed = joined.filter(
        F.col("c.customer_id").isNotNull()
        & F.col("s.customer_id").isNotNull()
        & (
            (F.col("c.kyc_tier") != F.col("s.kyc_tier"))
            | (F.col("c.city") != F.col("s.city"))
            | (F.col("c.risk_segment") != F.col("s.risk_segment"))
        )
    )

    expired_rows = changed.select(
        F.col("c.customer_id"), F.col("c.phone_hash"), F.col("c.kyc_tier"),
        F.col("c.city"), F.col("c.risk_segment"), F.col("c.effective_from"),
        F.lit(run_date).alias("effective_to"), F.lit(False).alias("is_current"),
    )

    new_versions = changed.select(
        F.col("s.customer_id"), F.col("s.phone_hash"), F.col("s.kyc_tier"),
        F.col("s.city"), F.col("s.risk_segment"), F.col("s.effective_from"),
        F.col("s.effective_to"), F.col("s.is_current"),
    )

    unchanged = joined.filter(
        F.col("c.customer_id").isNotNull()
        & (
            F.col("s.customer_id").isNull()
            | (
                (F.col("c.kyc_tier") == F.col("s.kyc_tier"))
                & (F.col("c.city") == F.col("s.city"))
                & (F.col("c.risk_segment") == F.col("s.risk_segment"))
            )
        )
    ).select("c.*")

    brand_new = joined.filter(F.col("c.customer_id").isNull()).select("s.*")

    return historical.unionByName(unchanged).unionByName(expired_rows).unionByName(new_versions).unionByName(brand_new)
