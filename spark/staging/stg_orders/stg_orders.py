from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from datetime import datetime, timedelta
import argparse

BUCKET = "de-course"
MINIO_ENDPOINT = "http://minio:9000"
MINIO_USER = "minioadmin"
MINIO_PASSWORD = "minioadmin"

RAW_ORDERS_PATH = f"s3a://{BUCKET}/raw/orders"
STG_ORDERS_PATH = f"s3a://{BUCKET}/staging/stg_orders"

parser = argparse.ArgumentParser()
parser.add_argument("--load-date", required=True)
args = parser.parse_args()

load_date = datetime.strptime(args.load_date, "%Y-%m-%d").date()
start_date = load_date - timedelta(days=3)

spark = (
    SparkSession.builder
    .master("spark://spark-master:7077")
    .appName("stg-orders")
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
    spark.read.parquet(RAW_ORDERS_PATH)
    .filter(
        (F.col("order_created_dt") >= start_date) & (F.col("order_created_dt") < load_date)
    )
)

df_stg = df_raw.select(
    F.col("order_id"),
    F.col("customer_id"),
    F.col("order_created_at").cast("timestamp").alias("ordered_at"),
    F.col("order_created_at").cast("date").alias("order_date"),
    F.col("status").alias("order_status"),
    F.col("total_amount").alias("order_amount"),
    (F.col("status") == "test").alias("is_test_order"),
)

(
    df_stg.write
    .format("parquet")
    .mode("overwrite")
    .partitionBy("order_date")
    .save(STG_ORDERS_PATH)
)

print(f"Сохранено: {STG_ORDERS_PATH}, строк: {df_stg.count()}")
spark.stop()