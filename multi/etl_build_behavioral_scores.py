from pyspark.sql import SparkSession
from datetime import datetime

spark = (
    SparkSession.builder
    .appName("ETL_Pipeline_Behavioral_Scoring")
    .enableHiveSupport()
    .getOrCreate()
)

load_date = datetime.now().strftime("%Y-%m-%d")

print(f"[Part4] Starting behavioral scoring for load_date={load_date}")
print("[Part4] Reading: staging_db.customer_features_stage")
print("[Part4] Writing: staging_db.customer_score_stage")

df_scores = spark.sql(f"""
    WITH feat AS (
        SELECT * FROM staging_db.customer_features_stage
    ),
    txn_90d AS (
        SELECT
            a.customer_id,
            COUNT(DISTINCT t.txn_id) AS txn_cnt_90d,
            SUM(CASE WHEN t.txn_type = 'DEBIT' THEN t.amount ELSE 0 END) AS debit_90d,
            SUM(CASE WHEN t.txn_type = 'CREDIT' THEN t.amount ELSE 0 END) AS credit_90d,
            MAX(t.txn_date) AS last_txn_date_90d
        FROM staging_db.account a
        JOIN staging_db.transaction t
            ON a.account_id = t.account_id
        WHERE t.load_date = '{load_date}'
          AND t.txn_date >= DATE_SUB(CURRENT_DATE(), 90)
        GROUP BY a.customer_id
    ),
    baseline AS (
        SELECT
            segment_name,
            region,
            AVG(total_debit) AS avg_debit_peer,
            STDDEV_SAMP(total_debit) AS std_debit_peer,
            AVG(txn_count) AS avg_txn_peer,
            STDDEV_SAMP(txn_count) AS std_txn_peer
        FROM feat
        GROUP BY segment_name, region
    )
    SELECT
        f.*,
        t.txn_cnt_90d,
        t.debit_90d,
        t.credit_90d,
        t.last_txn_date_90d,

        CASE
            WHEN b.std_debit_peer IS NULL OR b.std_debit_peer = 0 THEN 0
            WHEN (f.total_debit - b.avg_debit_peer) / b.std_debit_peer >= 3 THEN 1
            ELSE 0
        END AS debit_spike_flag,

        CASE
            WHEN b.std_txn_peer IS NULL OR b.std_txn_peer = 0 THEN 0
            WHEN (f.txn_count - b.avg_txn_peer) / b.std_txn_peer >= 3 THEN 1
            ELSE 0
        END AS txn_velocity_spike_flag,

        (
            10 * COALESCE(f.debit_limit_breach_flag,0) +
            10 * COALESCE(f.credit_limit_breach_flag,0) +
            15 * COALESCE(CASE WHEN f.merchant_risk_band = 'HIGH' THEN 1 ELSE 0 END,0) +
            20 * COALESCE(CASE WHEN f.activity_band = 'HIGH_ACTIVITY' THEN 1 ELSE 0 END,0) +
            25 * COALESCE(CASE
                WHEN b.std_debit_peer IS NULL OR b.std_debit_peer = 0 THEN 0
                WHEN (f.total_debit - b.avg_debit_peer) / b.std_debit_peer >= 3 THEN 1
                ELSE 0
            END,0) +
            20 * COALESCE(CASE
                WHEN b.std_txn_peer IS NULL OR b.std_txn_peer = 0 THEN 0
                WHEN (f.txn_count - b.avg_txn_peer) / b.std_txn_peer >= 3 THEN 1
                ELSE 0
            END,0)
        ) AS internal_behavior_score

    FROM feat f
    LEFT JOIN txn_90d t
        ON f.customer_id = t.customer_id
    LEFT JOIN baseline b
        ON f.segment_name = b.segment_name
       AND f.region = b.region
""")

df_scores.write.mode("overwrite").saveAsTable("staging_db.customer_score_stage")

print("[Part4] Completed successfully")
