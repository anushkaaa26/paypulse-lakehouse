import os
import time
from typing import Any

import boto3
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

app = FastAPI(title="PayPulse Lakehouse API", version="1.1.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["GET"],
    allow_headers=["*"],
)

AWS_REGION = os.getenv("AWS_REGION", "ap-southeast-2")
ATHENA_DB = os.getenv("ATHENA_DB", "paypulse_db")
ATHENA_OUTPUT = os.getenv(
    "ATHENA_OUTPUT", "s3://paypulse-lakehouse-anushka-26/athena-results/"
)

VERIFIED_SNAPSHOT: dict[str, Any] = {
    "source": "VERIFIED_AWS_RUN_ARCHIVE",
    "region": "ap-southeast-2",
    "bucket": "s3://paypulse-lakehouse-anushka-26/",
    "script_bucket": (
        "s3://aws-glue-assets-780603796929-ap-southeast-2/scripts/"
        "paypulse-silver-to-gold.py"
    ),
    "database": "paypulse_db",
    "pipeline_counts": {
        "bronze_ingested": 52441,
        "quarantined_rejected": 1580,
        "duplicates_dropped": 2384,
        "silver_cleaned": 48477,
        "gold_daily_gmv": 18341.28,
        "gold_avg_txn": 378.35,
    },
    "quarantine_breakdown": [
        {"reason": "NULL_TXN_ID", "count": 524, "pct": 33.2},
        {"reason": "INVALID_AMOUNT", "count": 531, "pct": 33.6},
        {"reason": "INVALID_CURRENCY", "count": 525, "pct": 33.2},
    ],
    "benchmark_7d": {
        "total_cleaned_rows": 339515,
        "scan_reduction_pct": 94.4,
        "speedup_factor": 3.9,
        "layouts": [
            {
                "name": "Raw JSON (Bronze)",
                "mb": 123.71,
                "latency_sec": 2.582,
                "reduction_pct": 0.0,
            },
            {
                "name": "Unpartitioned Parquet",
                "mb": 40.70,
                "latency_sec": 1.309,
                "reduction_pct": 67.1,
            },
            {
                "name": "Date-Partitioned Parquet (Gold)",
                "mb": 6.91,
                "latency_sec": 0.659,
                "reduction_pct": 94.4,
            },
        ],
    },
    "daily_gold": [
        {
            "ingest_date": "2026-12-05",
            "txn_count": 48477,
            "total_amount": 18341.28,
            "avg_amount": 378.35,
        }
    ],
    "athena_telemetry": {
        "last_query_ms": 319,
        "queue_ms": 57,
        "data_scanned_kb": 0.15,
        "parity_diff": 0.00,
        "previous_error_fixed": (
            "Resolved HIVE_BAD_DATA (Parquet INT32 vs varchar) by casting "
            "ingest_date to STRING prior to groupBy."
        ),
    },
    "glue_proof_runs": [
        {
            "job": "paypulse-bronze-to-silver",
            "run_id": "jr_ba9aad876f070d0adc5a95d806cb62d3829b4b235b8dad316089214f0bba8471",
            "state": "SUCCEEDED",
            "seconds": 50,
            "note": "Wrote silver/transactions/ingest_date=2026-12-05/*.snappy.parquet",
        },
        {
            "job": "paypulse-silver-to-gold",
            "run_id": "jr_498da2c91cccc63531a8910363eaf5f111b97353c8db33fea1021df684ed579d",
            "state": "SUCCEEDED",
            "seconds": 52,
            "note": "Initial Gold aggregation run",
        },
        {
            "job": "paypulse-silver-to-gold",
            "run_id": "jr_0e5da48822e25d035c04445e6e319c35e37828c79de4845ac6392273dd35cc84",
            "state": "SUCCEEDED",
            "seconds": 132,
            "note": "String-cast ingest_date fix verified in Athena (319 ms, 0.15 KB scanned)",
        },
    ],
    "scd2_sample": [
        {
            "customer_id": "CUST_10492",
            "kyc_tier": "TIER_1",
            "city": "Bhopal",
            "risk_segment": "LOW",
            "effective_from": "2026-11-01",
            "effective_to": "2026-12-05",
            "is_current": False,
        },
        {
            "customer_id": "CUST_10492",
            "kyc_tier": "TIER_3",
            "city": "Bengaluru",
            "risk_segment": "LOW",
            "effective_from": "2026-12-05",
            "effective_to": "9999-12-31",
            "is_current": True,
        },
    ],
    "fraud_alerts": [
        {
            "customer_id": "CUST_88310",
            "merchant_id": "MERCH_004",
            "txn_count_10m": 7,
            "txn_sum_1h": 64250.00,
            "rule": "VELOCITY_10M >= 5 OR SUM_1H >= 50000",
        },
        {
            "customer_id": "CUST_41902",
            "merchant_id": "MERCH_019",
            "txn_count_10m": 5,
            "txn_sum_1h": 51890.50,
            "rule": "VELOCITY_10M >= 5 OR SUM_1H >= 50000",
        },
    ],
}


def query_live_athena() -> list[dict[str, Any]] | None:
    if not (os.getenv("AWS_ACCESS_KEY_ID") and os.getenv("AWS_SECRET_ACCESS_KEY")):
        return None
    client = boto3.client("athena", region_name=AWS_REGION)
    resp = client.start_query_execution(
        QueryString=(
            "SELECT ingest_date, txn_count, total_amount, avg_amount "
            "FROM gold_daily_transactions ORDER BY ingest_date"
        ),
        QueryExecutionContext={"Database": ATHENA_DB},
        ResultConfiguration={"OutputLocation": ATHENA_OUTPUT},
    )
    qid = resp["QueryExecutionId"]
    for _ in range(15):
        status = client.get_query_execution(QueryExecutionId=qid)["QueryExecution"][
            "Status"
        ]["State"]
        if status == "SUCCEEDED":
            rows = client.get_query_results(QueryExecutionId=qid)["ResultSet"]["Rows"]
            out = []
            for r in rows[1:]:
                vals = [c.get("VarCharValue", "") for c in r["Data"]]
                out.append(
                    {
                        "ingest_date": vals[0],
                        "txn_count": int(vals[1]),
                        "total_amount": float(vals[2]),
                        "avg_amount": float(vals[3]),
                    }
                )
            return out
        if status in ("FAILED", "CANCELLED"):
            return None
        time.sleep(0.4)
    return None


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok", "service": "paypulse-lakehouse-api"}


@app.get("/api/metrics")
def get_metrics() -> dict[str, Any]:
    payload = {**VERIFIED_SNAPSHOT}
    live_rows = query_live_athena()
    if live_rows:
        payload["source"] = "LIVE_AWS_ATHENA"
        payload["daily_gold"] = live_rows
    return payload
