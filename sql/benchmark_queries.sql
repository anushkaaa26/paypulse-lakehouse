-- Query 1: Daily GMV by Merchant Category (Run on Bronze JSON vs Gold Partitioned Parquet)
SELECT mcc_category, COUNT(txn_id) AS txn_count, ROUND(SUM(amount), 2) AS total_gmv
FROM paypulse_gold.fact_transactions
WHERE txn_date = '2026-12-05' AND decision = 'APPROVE'
GROUP BY mcc_category
ORDER BY total_gmv DESC;

-- Query 2: Top High-Velocity Fraud Alerts
SELECT customer_id, COUNT(*) AS flagged_txns, MAX(txn_count_10m) AS max_10m_burst
FROM paypulse_gold.fact_transactions
WHERE txn_date = '2026-12-05' AND is_high_velocity_flag = true
GROUP BY customer_id
ORDER BY flagged_txns DESC
LIMIT 20;
