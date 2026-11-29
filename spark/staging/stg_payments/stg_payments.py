from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from datetime import datetime, timedelta
import argparse

BUCKET = "de-course"
MINIO_ENDPOINT = "http://minio:9000"
MINIO_USER = "minioadmin"
MINIO_PASSWORD = "minioadmin"

RAW_PAYMENTS_PATH = f"s3a://{BUCKET}/raw/payments"
STG_PAYMENTS_PATH = f"s3a://{BUCKET}/staging/stg_payments"

parser = argparse.ArgumentParser()
parser.add_argument("--load-date", required=True)
args = parser.parse_args()

load_date = datetime.strptime(args.load_date, "%Y-%m-%d").date()
start_date = load_date - timedelta(days=3)

spark = (
    SparkSession.builder
    .master("spark://spark-master:7077")
    .appName("stg-payments")
    .config("spark.driver.host", "ubuntu-vm")
    .config("spark.dynamicAllocation.enabled", "false")
    .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
    .config("spark.hadoop.fs.s3a.access.key", MINIO_USER)
    .config("spark.hadoop.fs.s3a.secret.key", MINIO_PASSWORD)
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
    .getOrCreate()
)

df_raw = (
    spark.read.parquet(RAW_PAYMENTS_PATH)
    .filter(
        ((F.col("paid_dt") >= start_date) & (F.col("paid_dt") < load_date))
        | F.col("paid_dt").isNull()
    )
)

df_stg = df_raw.select(
    F.col("payment_id"),
    F.col("order_id"),
    F.col("paid_at"),
    F.col("payment_status"),
    F.col("amount"),
    ((F.col("payment_status") == "success") & (F.col("amount") < 0)).alias("is_refund"),
    F.to_date("paid_at").alias("paid_dt"),
)

(
    df_stg.write
    .format("parquet")
    .mode("overwrite")
    .partitionBy("paid_dt")
    .save(STG_PAYMENTS_PATH)
)

print(f"Сохранено: {STG_PAYMENTS_PATH}, строк: {df_stg.count()}")
spark.stop()