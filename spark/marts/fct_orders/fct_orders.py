from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from datetime import datetime, timedelta
import argparse

BUCKET = "de-course"
MINIO_ENDPOINT = "http://minio:9000"
MINIO_USER = "minioadmin"
MINIO_PASSWORD = "minioadmin"

INT_PATH = f"s3a://{BUCKET}/intermediate/int_orders_with_payments"
FCT_PATH = f"s3a://{BUCKET}/marts/fct_orders"

parser = argparse.ArgumentParser()
parser.add_argument("--load-date", required=True)
args = parser.parse_args()

load_date = datetime.strptime(args.load_date, "%Y-%m-%d").date()
start_date = load_date - timedelta(days=3)

spark = (
    SparkSession.builder
    .master("spark://spark-master:7077")
    .appName("fct-orders")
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

df_fct = (
    spark.read.parquet(INT_PATH)
    .filter(
        (F.col("order_date") >= start_date) & (F.col("order_date") < load_date)
    )
    .filter(~F.col("is_test_order"))
    .select(
        F.col("order_id"),
        F.col("customer_id"),
        F.col("order_date"),
        F.col("ordered_at"),
        F.col("order_status"),
        F.col("order_amount"),
        F.col("paid_amount"),
        F.col("refunded_amount"),
        F.col("net_paid_amount"),
        F.col("successful_payments_count"),
        F.col("first_paid_at"),
        F.col("is_confirmed"),
    )
)

(
    df_fct.write
    .format("parquet")
    .mode("overwrite")
    .partitionBy("order_date")
    .save(FCT_PATH)
)

print(f"Сохранено: {FCT_PATH}, строк: {df_fct.count()}")
spark.stop()