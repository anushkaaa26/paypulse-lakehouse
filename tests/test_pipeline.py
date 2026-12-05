import pytest
from pyspark.sql import SparkSession

from src.transforms.cleaning import TXN_SCHEMA, run_bronze_to_silver
from src.transforms.fraud_features import (
    compute_fraud_velocity,
    compute_salted_merchant_gmv,
)
from src.transforms.scd2 import apply_scd2


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.master("local[2]")
        .appName("paypulse-tests")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    yield session
    session.stop()


def test_bronze_to_silver(spark):
    rows = [
        ("t1", "c1", "m1", "+919999999999", "a@okaxis", "1234", 500.0, "INR", "APPROVE", "OK", "2026-12-05T10:00:00", "2026-12-05"),
        ("t1", "c1", "m1", "+919999999999", "a@okaxis", "1234", 500.0, "INR", "APPROVE", "OK", "2026-12-05T10:00:05", "2026-12-05"),
        (None, "c2", "m1", "+918888888888", "b@okaxis", "5678", 200.0, "INR", "APPROVE", "OK", "2026-12-05T10:01:00", "2026-12-05"),
        ("t3", "c3", "m2", "+917777777777", "c@okaxis", "9012", -50.0, "INR", "DECLINE", "ERR", "2026-12-05T10:02:00", "2026-12-05"),
    ]
    silver, quarantine = run_bronze_to_silver(spark.createDataFrame(rows, schema=TXN_SCHEMA))
    assert silver.count() == 1
    assert "customer_phone" not in silver.columns
    assert quarantine.count() == 2


def test_scd2_tracks_history(spark):
    day1 = spark.createDataFrame([("CUST_1", "999", "u@ok", "BASIC", "Delhi", "LOW", "2026-12-04")],
                                 ["customer_id", "phone", "upi_vpa", "kyc_tier", "city", "risk_segment", "updated_at"])
    dim1 = apply_scd2(None, day1, "2026-12-04")
    day2 = spark.createDataFrame([("CUST_1", "999", "u@ok", "PREMIUM", "Delhi", "LOW", "2026-12-05")],
                                 ["customer_id", "phone", "upi_vpa", "kyc_tier", "city", "risk_segment", "updated_at"])
    dim2 = apply_scd2(dim1, day2, "2026-12-05")
    assert dim2.count() == 2
    assert dim2.filter("is_current = true").collect()[0]["kyc_tier"] == "PREMIUM"


def test_fraud_velocity_and_salting(spark):
    rows = [
        (f"t{i}", "c1", "MCH_0001", 15000.0, f"2026-12-05T10:0{i}:00") for i in range(5)
    ]
    df = spark.createDataFrame(rows, ["txn_id", "customer_id", "merchant_id", "amount", "event_ts"])
    vel = compute_fraud_velocity(df)
    assert vel.filter("is_high_velocity_flag = true").count() >= 1
    gmv = compute_salted_merchant_gmv(df, num_salts=4).collect()[0]
    assert gmv["total_gmv"] == 75000.0
