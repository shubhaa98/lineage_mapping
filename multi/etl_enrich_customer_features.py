from pyspark.sql import SparkSession
from datetime import datetime

spark = (
    SparkSession.builder
    .appName("ETL_Pipeline_Enrich_Customer_Features")
    .enableHiveSupport()
    .getOrCreate()
)

load_date = datetime.now().strftime("%Y-%m-%d")

print(f"[Part3] Starting feature enrichment for load_date={load_date}")
print("[Part3] Reading: staging_db.nested_layer_stage")
print("[Part3] Writing: staging_db.customer_features_stage")

df_enriched = spark.sql(f"""
    WITH base AS (
        SELECT
            n.*,
            (n.total_credit - n.total_debit) AS net_flow,
            CASE
                WHEN n.txn_count = 0 THEN 0
                ELSE (n.total_debit + n.total_credit) / n.txn_count
            END AS avg_txn_amount,
            CASE
                WHEN n.total_debit = 0 THEN NULL
                ELSE n.total_credit / n.total_debit
            END AS credit_to_debit_ratio
        FROM staging_db.nested_layer_stage n
    ),
    lim AS (
        SELECT
            account_id,
            MAX(daily_debit_limit) AS daily_debit_limit,
            MAX(daily_credit_limit) AS daily_credit_limit
        FROM core_db.account_limits
        WHERE active_flag = 'Y'
        GROUP BY account_id
    ),
    fx AS (
        SELECT region, currency_code
        FROM core_db.region_currency_map
        WHERE active_flag = 'Y'
    ),
    fx_rate AS (
        SELECT currency_code, rate_to_usd
        FROM core_db.fx_rates
        WHERE as_of_date = '{load_date}'
    ),
    merch_risk AS (
        SELECT
            merchant_category,
            CASE
                WHEN merchant_category IN ('GAMBLING','CRYPTO','HIGH_RISK_SERVICES') THEN 'HIGH'
                WHEN merchant_category IN ('TRAVEL','LUXURY_RETAIL') THEN 'MEDIUM'
                ELSE 'LOW'
            END AS merchant_risk_band
        FROM core_db.merchant_category_risk_map
    )
    SELECT
        b.*,

        lim.daily_debit_limit,
        lim.daily_credit_limit,
        CASE WHEN lim.daily_debit_limit IS NOT NULL AND b.total_debit > lim.daily_debit_limit THEN 1 ELSE 0 END AS debit_limit_breach_flag,
        CASE WHEN lim.daily_credit_limit IS NOT NULL AND b.total_credit > lim.daily_credit_limit THEN 1 ELSE 0 END AS credit_limit_breach_flag,

        fx.currency_code,
        fxr.rate_to_usd,
        CASE
            WHEN fxr.rate_to_usd IS NULL THEN NULL
            ELSE b.net_flow * fxr.rate_to_usd
        END AS net_flow_usd,

        mr.merchant_risk_band,

        CASE
            WHEN b.txn_count >= 50 AND b.total_debit >= 5000 THEN 'HIGH_ACTIVITY'
            WHEN b.txn_count >= 15 THEN 'MEDIUM_ACTIVITY'
            ELSE 'LOW_ACTIVITY'
        END AS activity_band
    FROM base b
    LEFT JOIN lim
        ON b.account_id = lim.account_id
    LEFT JOIN fx
        ON b.region = fx.region
    LEFT JOIN fx_rate fxr
        ON fx.currency_code = fxr.currency_code
    LEFT JOIN merch_risk mr
        ON b.merchant_category = mr.merchant_category
""")

df_enriched.write.mode("overwrite").saveAsTable("staging_db.customer_features_stage")

print("[Part3] Completed successfully")
