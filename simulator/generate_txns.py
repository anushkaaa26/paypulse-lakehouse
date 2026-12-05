import csv
import json
import os
import random
import uuid
from datetime import datetime, timedelta

from faker import Faker

fake = Faker("en_IN")
random.seed(42)

OUTPUT_DIR = "data/bronze"
NUM_CUSTOMERS = 2_000
NUM_MERCHANTS = 100
NUM_TXNS = 50_000  # Increase to 1_000_000 for AWS Athena benchmark

HOT_MERCHANTS = ["MCH_0001", "MCH_0002", "MCH_0003"]
DECISIONS = [
    ("APPROVE", "OK"), ("APPROVE", "OK"), ("APPROVE", "OK"),
    ("DECLINE", "RISK_LIMIT"), ("DECLINE", "INSUFFICIENT_FUNDS"),
]
CATEGORIES = ["E-Commerce", "Food Delivery", "Groceries", "Utilities", "Travel", "Electronics"]


def generate_customers(path: str) -> list[str]:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    customer_ids = []
    with open(path, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["customer_id", "phone", "upi_vpa", "kyc_tier", "city", "risk_segment", "updated_at"])
        for i in range(1, NUM_CUSTOMERS + 1):
            cid = f"CUST_{i:05d}"
            customer_ids.append(cid)
            writer.writerow([
                cid,
                f"+91{random.randint(6000000000, 9999999999)}",
                f"{fake.user_name()}{i}@okaxis",
                random.choice(["BASIC", "FULL", "PREMIUM"]),
                fake.city(),
                random.choice(["LOW", "MEDIUM", "HIGH"]),
                "2026-12-05",
            ])
    return customer_ids


def generate_merchants(path: str) -> list[str]:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    merchant_ids = []
    with open(path, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["merchant_id", "merchant_name", "mcc_category", "risk_tier"])
        for i in range(1, NUM_MERCHANTS + 1):
            mid = f"MCH_{i:04d}"
            merchant_ids.append(mid)
            name = f"MegaMart_{i}" if mid in HOT_MERCHANTS else fake.company()
            writer.writerow([mid, name, random.choice(CATEGORIES), random.choice(["LOW", "MEDIUM", "HIGH"])])
    return merchant_ids


def generate_transactions(path: str, customer_ids: list[str], merchant_ids: list[str]) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    base_time = datetime(2026, 12, 5, 0, 0, 0)
    records = []

    for _ in range(NUM_TXNS):
        txn_id = str(uuid.uuid4())
        cid = random.choice(customer_ids)
        mid = random.choice(HOT_MERCHANTS) if random.random() < 0.40 else random.choice(merchant_ids)
        decision, reason = random.choice(DECISIONS)
        ts = base_time + timedelta(seconds=random.randint(0, 86399))

        record = {
            "txn_id": txn_id,
            "customer_id": cid,
            "merchant_id": mid,
            "customer_phone": f"+91{random.randint(6000000000, 9999999999)}",
            "upi_vpa": f"user_{cid.lower()}@okhdfcbank",
            "card_last4": f"{random.randint(1000, 9999)}",
            "amount": round(random.uniform(10.0, 25000.0), 2),
            "currency": "INR",
            "decision": decision,
            "reason_code": reason,
            "event_ts": ts.isoformat(),
            "txn_date": ts.strftime("%Y-%m-%d"),
        }

        r = random.random()
        if r < 0.01:
            record["txn_id"] = None
        elif r < 0.02:
            record["amount"] = -150.0
        elif r < 0.03:
            record["currency"] = "INVALID"

        records.append(record)

        if random.random() < 0.05 and record["txn_id"] is not None:
            dup = record.copy()
            dup["event_ts"] = (ts + timedelta(seconds=5)).isoformat()
            records.append(dup)

    with open(path, "w") as f:
        f.writelines(json.dumps(rec) + "\n" for rec in records)
    print(f"Generated {len(records):,} transaction records -> {path}")


if __name__ == "__main__":
    c_ids = generate_customers(f"{OUTPUT_DIR}/customers/customers.csv")
    m_ids = generate_merchants(f"{OUTPUT_DIR}/merchants/merchants.csv")
    generate_transactions(f"{OUTPUT_DIR}/transactions/ingest_date=2026-12-05/txns.json", c_ids, m_ids)
