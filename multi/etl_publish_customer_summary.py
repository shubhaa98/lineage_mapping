from pyspark.sql import SparkSession
from datetime import datetime

spark = (
    SparkSession.builder
    .appName("ETL_Pipeline_Publish_Customer_Summary_V1")
    .enableHiveSupport()
    .getOrCreate()
)

load_date = datetime.now().strftime("%Y-%m-%d")

print(f"[Part2] Starting publish v1 for load_date={load_date}")
print("[Part2] Reading: staging_db.nested_layer_stage")
print("[Part2] Writing: final_db.customer_summary")

df_final = spark.sql(f"""
    SELECT
        n.customer_id,
        COUNT(DISTINCT n.account_id) AS total_accounts,
        SUM(n.total_debit) AS total_debit,
        SUM(n.total_credit) AS total_credit,
        MAX(n.last_txn_date) AS last_txn_date,
        n.segment_name,
        n.region,
        n.product_name,
        n.product_category,
        n.branch_name,
        n.branch_region,
        n.merchant_category,
        risk.risk_score
    FROM staging_db.nested_layer_stage n
    LEFT JOIN (
        SELECT customer_id, AVG(score) AS risk_score
        FROM core_db.risk_assessment
        WHERE as_of_date = '{load_date}'
        GROUP BY customer_id
    ) risk
        ON n.customer_id = risk.customer_id
    GROUP BY
        n.customer_id, n.segment_name, n.region, n.product_name,
        n.product_category, n.branch_name, n.branch_region,
        n.merchant_category, risk.risk_score
""")

df_final.write.mode("overwrite").saveAsTable("final_db.customer_summary")

print("[Part2] Completed successfully")
