# PayPulse: Event-Driven Digital Payments Lakehouse on AWS

Serverless Medallion Lakehouse (**Bronze → Silver → Gold**) built on **AWS S3, SQS (+DLQ), Lambda, Step Functions, AWS Glue (PySpark), SNS, and Amazon Athena** for UPI-style digital payment analytics, fraud velocity detection, and FinOps cost optimization.

> **System Context:** Designed as the downstream **OLAP** analytical twin to [AP2-Guard](https://ap2-guard.vercel.app/) (**OLTP** sub-millisecond payment authorization), ingesting the same payment decision event schema (`txn_id`, `merchant_id`, `amount`, `decision`, `reason_code`, `event_ts`).

## Architecture

```text
Python UPI Simulator (AP2-Guard schema: dupes, nulls, hot-merchant skew)
       │
       ▼
Amazon S3 (Bronze: Raw JSON + Daily CSV Dimensions)
       │  (S3 Event Notification)
       ▼
Amazon SQS Queue ──────────► SQS Dead-Letter Queue (DLQ) ──► Amazon SNS Alert
       │
       ▼
AWS Lambda (Lightweight Validator -> triggers Step Functions)
       │
       ▼
AWS Step Functions (Retries, Catch Blocks, SNS Failure Alerts)
       │
       ├──► AWS Glue Job 1 (PySpark: Bronze -> Silver)
       │       • Explicit StructType schema, Window deduplication, SHA-256 PII masking
       │       • Data Quality Gate -> Invalid rows -> S3 Quarantine + SNS Alert
       │       • Idempotent dynamic partition overwrite -> S3 Silver (Parquet)
       │
       └──► AWS Glue Job 2 (PySpark: Silver -> Gold)
               • Star Schema (fact_transactions, dim_customer SCD-2, dim_merchant)
               • 10-min/1-hr Fraud Velocity Windows, Broadcast Join, Skew Salting
               • Partitioned Parquet -> S3 Gold + pipeline_audit_log
                      │
                      ▼
       AWS Glue Data Catalog ──► Amazon Athena (SQL Analytics & Cost Benchmark)
Key Data Engineering Features
Medallion Architecture & Idempotency: Dynamic partition overwrite ensures re-running a failed date partition never duplicates rows.

Data Quality Gate & Quarantine: Routes malformed records (NULL_TXN_ID, INVALID_AMOUNT, INVALID_CURRENCY) to quarantine/ with rejection reasons.

PII Compliance: Masks customer_phone, upi_vpa, and card_last4 via salted SHA-256 hashing before Silver.

SCD Type 2 (dim_customer): Tracks historical changes in kyc_tier, city, and risk_segment.

Spark Optimizations: Rolling 10-minute/1-hour fraud velocity window functions, broadcast() join for dim_merchant, two-stage salting to eliminate hot-merchant data skew, and coalesce() small-file compaction.

CI/CD & IaC: Modular PySpark package validated with Pytest and Ruff in GitHub Actions; AWS resources defined in Terraform (infra/main.tf).

Quickstart (Local)
Bash
python simulator/generate_txns.py
PYTHONPATH=. python src/jobs/bronze_to_silver.py
PYTHONPATH=. python src/jobs/silver_to_gold.py
PYTHONPATH=. pytest -v
ruff check .

## Storage & Cost Benchmark (7-Day Dataset: 339,515 Cleaned Rows)

| Storage Layout | Data Scanned (MB) | Query Time (s) | Reduction vs. JSON | Projected Athena Cost (1,000 q/mo @ $5/TB) |
| :--- | :---: | :---: | :---: | :---: |
| **Raw JSON (Bronze)** | 123.71 MB | 2.582 s | — | $0.5899 |
| **Unpartitioned Parquet** | 40.70 MB | 1.309 s | -67.1% | $0.1941 |
| **Date-Partitioned Parquet (Gold)** | **6.91 MB** | **0.659 s** | **-94.4%** | **$0.0330** |

* **Headline Result:** Reduced data scanned by **94.4%** and query latency by **3.9x** via columnar Parquet compression and `txn_date` partition pruning.
* **Idempotency Proof:** Re-running the `2026-12-05` partition with dynamic partition overwrite preserved the exact row count (`339,515` before == `339,515` after).
