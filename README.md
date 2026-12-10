<div align="center">

# PayPulse

**Event-driven digital payments lakehouse on AWS**

A serverless **data engineering** project: a Medallion **data lakehouse** and **ETL pipeline** (Bronze → Silver → Gold) on AWS for UPI-style payment analytics, fraud velocity detection and FinOps cost optimisation. Built with S3, SQS, Lambda, Step Functions, AWS Glue (PySpark), Amazon Athena and Terraform.

[![Live demo](https://img.shields.io/badge/live%20demo-paypulse--lakehouse.vercel.app-black)](https://paypulse-lakehouse.vercel.app)
![AWS Glue 6.0](https://img.shields.io/badge/AWS%20Glue-6.0-FF9900)
![PySpark](https://img.shields.io/badge/PySpark-Medallion-E25A1C)
![Terraform](https://img.shields.io/badge/IaC-Terraform-7B42BC)
![Tests](https://img.shields.io/badge/tests-pytest%20%2B%20ruff-0A9EDC)

</div>

<!-- Add a hero screenshot of the PayPulse Horizon dashboard here, e.g. ![PayPulse Horizon](docs/horizon.png) -->

## Headline results

Measured on a 7-day dataset of **339,515 cleaned rows**.

| 94.4% | 3.9× | 100% |
| :---: | :---: | :---: |
| less data scanned in Athena (123.71 MB → 6.91 MB) | faster query (2.582 s → 0.659 s) | row-count match after re-running a partition (idempotent) |

Details and methodology are in [Storage & cost benchmark](#storage--cost-benchmark).

## Why PayPulse

PayPulse is the downstream **OLAP analytical twin** of **AP2-Guard**, an OLTP service that authorises payments in sub-millisecond time. It ingests the same payment decision event schema, so every decision AP2-Guard makes becomes queryable history:

```text
txn_id · merchant_id · amount · decision · reason_code · event_ts
```

From that stream PayPulse builds a star schema, computes rolling fraud-velocity features, and lays data out so Athena queries stay cheap as volume grows.

## Architecture

```mermaid
flowchart TD
    SIM["Python UPI simulator<br/>dupes · nulls · hot-merchant skew"] --> BRONZE[("S3 Bronze<br/>raw JSON + daily CSV dimensions")]
    BRONZE -->|"S3 event notification"| SQS["SQS queue"]
    SQS -.->|"failed messages"| DLQ["SQS dead-letter queue"]
    DLQ --> SNS["SNS alerts"]
    SQS --> LAM["Lambda validator"]
    LAM --> SFN["Step Functions<br/>retries · catch blocks · failure alerts"]
    SFN --> G1["Glue job 1 · Bronze → Silver<br/>schema · dedup · PII masking · DQ gate"]
    G1 --> SILVER[("S3 Silver<br/>Parquet")]
    G1 -.->|"invalid rows"| QUAR[("S3 quarantine")]
    G1 -.->|"DQ alert"| SNS
    SILVER --> G2["Glue job 2 · Silver → Gold<br/>star schema · SCD-2 · fraud windows"]
    G2 --> GOLD[("S3 Gold<br/>partitioned Parquet")]
    G2 --> AUDIT["pipeline_audit_log"]
    GOLD --> CAT["Glue Data Catalog"]
    CAT --> ATH["Amazon Athena<br/>SQL analytics + cost benchmark"]
```

| Stage | Service | Responsibility |
| :--- | :--- | :--- |
| Ingest | S3 → SQS (+ DLQ → SNS) | Raw JSON events and daily CSV dimensions land in Bronze. S3 notifications queue the work; poison messages go to the DLQ and raise an alert. |
| Validate | Lambda | Lightweight validator that starts the Step Functions execution. |
| Orchestrate | Step Functions | Retries, catch blocks and SNS failure alerts around both Glue jobs. |
| Bronze → Silver | Glue job 1 (PySpark) | Explicit schema, deduplication, PII masking, data quality gate, idempotent writes to Silver Parquet. |
| Silver → Gold | Glue job 2 (PySpark) | Star schema, SCD Type 2, fraud velocity windows, partitioned Parquet in Gold, audit log. |
| Serve | Glue Data Catalog + Athena | SQL analytics over Gold, plus the storage and cost benchmark. |

## Data model

**Gold star schema**

| Table | Type | Notes |
| :--- | :--- | :--- |
| `fact_transactions` | Fact | Partitioned by `txn_date`; carries the 10-minute and 1-hour fraud velocity features. |
| `dim_customer` | SCD Type 2 | Tracks history of `kyc_tier`, `city` and `risk_segment`. |
| `dim_merchant` | Dimension | Small, so it is broadcast-joined into the fact table. |
| `pipeline_audit_log` | Operational | Run-level audit record written by the Silver → Gold job. |

## Engineering highlights

| Area | What it does | Why it matters |
| :--- | :--- | :--- |
| Idempotent loads | Dynamic partition overwrite on `txn_date`. | Re-running a failed date never duplicates rows. |
| Data quality gate | Routes bad records to `quarantine/` with a rejection reason. | Bad data is isolated and auditable instead of silently dropped. |
| PII compliance | Salted SHA-256 hashing of `customer_phone`, `upi_vpa` and `card_last4` before Silver. | Raw identifiers never leave Bronze. |
| SCD Type 2 | History on `kyc_tier`, `city` and `risk_segment`. | Fraud and risk queries can be answered as of the time of the transaction. |
| Fraud velocity | Rolling 10-minute and 1-hour window functions. | Surfaces bursts of activity per customer or merchant. |
| Skew handling | Two-stage salting for hot merchants, `broadcast()` join for `dim_merchant`. | Avoids straggler tasks on skewed keys and a shuffle on the small dimension. |
| Small-file compaction | `coalesce()` before writing. | Fewer, larger Parquet files make Athena scans cheaper. |
| Failure handling | SQS DLQ, Step Functions retries and catch blocks, SNS alerts. | Failures are retried, contained and visible. |
| CI/CD and IaC | Pytest and Ruff in GitHub Actions; AWS resources in Terraform (`infra/main.tf`). | Reproducible, tested deployments. |

### Data quality rules

| Rejection reason | Meaning |
| :--- | :--- |
| `NULL_TXN_ID` | Event has no transaction ID. |
| `INVALID_AMOUNT` | Amount is missing or not a valid value. |
| `INVALID_CURRENCY` | Currency code is missing or unsupported. |

Duplicates are removed with a window function over the transaction key rather than being quarantined.

## Storage & cost benchmark

**Setup:** 7-day dataset, 339,515 cleaned rows, measured in Athena across three storage layouts.

| Storage layout | Data scanned | Query time | Reduction vs. JSON | Projected Athena cost† |
| :--- | :---: | :---: | :---: | :---: |
| Raw JSON (Bronze) | 123.71 MB | 2.582 s | — | $0.5899 |
| Unpartitioned Parquet | 40.70 MB | 1.309 s | −67.1% | $0.1941 |
| **Date-partitioned Parquet (Gold)** | **6.91 MB** | **0.659 s** | **−94.4%** | **$0.0330** |

- **Columnar format** (JSON → Parquet) cuts the scan by 67.1% because Athena reads only the columns a query needs.
- **Partition pruning** on `txn_date` takes the total reduction to 94.4%, with queries running 3.9× faster.

† Projected for 1,000 queries per month at $5 per TB scanned (1 TB = 1,048,576 MB): `cost = scanned_MB × 1,000 ÷ 1,048,576 × $5`. Athena bills a **10 MB minimum per query**, so the billed cost of the Gold layout would be about $0.048 (−91.9% vs. JSON) rather than $0.0330. The table shows raw bytes scanned; the relative savings hold at larger data volumes, where the minimum stops mattering.

<!-- Add: the exact benchmark query and the script that produced these numbers, e.g. "Reproduce with `python scripts/<benchmark script>.py`" -->

### Idempotency proof

Re-running the `2026-12-05` partition with dynamic partition overwrite left the row count unchanged: **339,515 before = 339,515 after**.

## Dashboard and API

- **PayPulse Horizon** is the TypeScript dashboard in `frontend/`, deployed at [paypulse-lakehouse.vercel.app](https://paypulse-lakehouse.vercel.app).
- A **FastAPI** service in `backend/` serves the data to it.
- An **AWS proof archive** documents the pipeline running on real AWS resources.

<!-- Add: dashboard screenshot, the main API endpoints, and where the AWS proof archive lives -->

## Tech stack

| Layer | Technologies |
| :--- | :--- |
| Cloud and orchestration | AWS S3, SQS (with dead-letter queue), Lambda, Step Functions, SNS, Glue Data Catalog |
| Processing | PySpark on AWS Glue 6.0, window functions, broadcast joins, key salting |
| Storage and analytics | Medallion architecture, Parquet, partition pruning, Amazon Athena, star schema, SCD Type 2 |
| Data quality and security | Schema enforcement, quarantine, SHA-256 PII masking, idempotent loads |
| Infrastructure and CI | Terraform, GitHub Actions, Pytest, Ruff |
| Application | FastAPI, TypeScript, Vercel |

**Topics:** data engineering · data lakehouse · ETL pipeline · Medallion architecture · AWS Glue · PySpark · Apache Spark · Amazon Athena · AWS Lambda · Step Functions · Terraform · serverless · data quality · fraud detection · fintech · UPI payments · FinOps · SCD Type 2 · Parquet

## Repository layout

```text
.
├── .github/workflows/   CI: Pytest + Ruff
├── backend/             FastAPI service
├── frontend/            PayPulse Horizon dashboard (TypeScript)
├── infra/               Terraform (main.tf): S3, SQS/DLQ, Lambda, Step Functions, Glue, SNS
├── lambda/              Lightweight validator that starts the Step Functions run
├── scripts/             7-day storage benchmark and idempotency verification
├── simulator/           UPI event generator (generate_txns.py)
├── sql/                 Athena SQL
├── src/                 PySpark package
│   └── jobs/            bronze_to_silver.py, silver_to_gold.py
└── tests/               Pytest suite
```

## Quickstart (local)

**Prerequisites:** Python 3.10+ and Java 11 or 17 (PySpark runs on the JVM).

```bash
git clone https://github.com/anushkaaa26/paypulse-lakehouse.git
cd paypulse-lakehouse

# Install dependencies (adjust if you keep a requirements file)
pip install pyspark pytest ruff

# 1. Generate simulated AP2-Guard-style events (with dupes, nulls and hot-merchant skew)
python simulator/generate_txns.py

# 2. Bronze -> Silver
PYTHONPATH=. python src/jobs/bronze_to_silver.py

# 3. Silver -> Gold
PYTHONPATH=. python src/jobs/silver_to_gold.py

# 4. Tests and lint
PYTHONPATH=. pytest -v
ruff check .
```

## Deploy to AWS

```bash
cd infra
terraform init
terraform plan
terraform apply
```

This provisions the S3 buckets, SQS queue and DLQ, Lambda validator, Step Functions state machine, Glue jobs and catalog, and SNS alerts. The Glue jobs run on AWS Glue 6.0.

<!-- Add: required Terraform variables, AWS region, and the Athena DDL / query order if relevant -->

## Testing and CI

GitHub Actions runs `pytest` and `ruff check .` on every push. The PySpark logic lives in a modular package under `src/`, so transformations are unit-tested locally without needing AWS.

## Scope and limitations

- The data is **synthetic**, produced by the simulator to mimic duplicates, nulls and hot-merchant skew. It demonstrates the pipeline's behaviour, not real traffic.
- Benchmark figures come from a 7-day, 339,515-row dataset. Absolute numbers will change at production scale; the relative savings are the point.
- Athena's 10 MB per-query minimum means the cost column understates the billed cost of very small scans (see the benchmark footnote).

## Author

Built by **Anushka Dhiman** ([@anushkaaa26](https://github.com/anushkaaa26)), a CSE (AIML) student at VIT Bhopal University working on data engineering and AI/ML projects.
