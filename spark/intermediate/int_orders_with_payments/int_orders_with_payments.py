from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from datetime import datetime, timedelta
import argparse

BUCKET = "de-course"
MINIO_ENDPOINT = "http://minio:9000"
MINIO_USER = "minioadmin"
MINIO_PASSWORD = "minioadmin"

STG_ORDERS_PATH = f"s3a://{BUCKET}/staging/stg_orders"
STG_PAYMENTS_PATH = f"s3a://{BUCKET}/staging/stg_payments"
INT_PATH = f"s3a://{BUCKET}/intermediate/int_orders_with_payments"

parser = argparse.ArgumentParser()
parser.add_argument("--load-date", required=True)
args = parser.parse_args()

load_date = datetime.strptime(args.load_date, "%Y-%m-%d").date()
start_date = load_date - timedelta(days=3)

spark = (
    SparkSession.builder
    .master("spark://spark-master:7077")
    .appName("int-orders-with-payments")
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

df_orders = (
    spark.read.parquet(STG_ORDERS_PATH)
    .filter(
        (F.col("order_date") >= start_date) & (F.col("order_date") < load_date)
    )
)

df_payments = (
    spark.read.parquet(STG_PAYMENTS_PATH)
    .filter(
        ((F.col("paid_dt") >= start_date) & (F.col("paid_dt") < load_date))
        | F.col("paid_dt").isNull()
    )
)

cond_paid = (F.col("payment_status") == "success") & (~F.col("is_refund"))

df_op = df_payments.groupBy("order_id").agg(
    F.count(F.when(cond_paid, 1)).alias("successful_payments_count"),
    F.coalesce(F.sum(F.when(cond_paid, F.col("amount"))), F.lit(0)).alias("paid_amount"),
    F.coalesce(-F.sum(F.when(F.col("is_refund"), F.col("amount"))), F.lit(0)).alias("refunded_amount"),
    F.min(F.when(cond_paid, F.col("paid_at"))).alias("first_paid_at"),
    F.count(F.when(F.col("payment_status") == "success", 1)).alias("success_operations_count"),
    F.count(F.when(F.col("payment_status") == "failed", 1)).alias("failed_operations_count"),
    F.count(F.when(F.col("payment_status") == "pending", 1)).alias("pending_operations_count"),
)

df_joined = df_orders.join(df_op, on="order_id", how="left")

df_int = df_joined.select(
    F.col("order_id"),
    F.col("customer_id"),
    F.col("ordered_at"),
    F.col("order_date"),
    F.col("order_status"),
    F.col("is_test_order"),
    F.col("order_amount"),
    F.coalesce(F.col("successful_payments_count"), F.lit(0)).alias("successful_payments_count"),
    F.coalesce(F.col("paid_amount"), F.lit(0)).alias("paid_amount"),
    F.coalesce(F.col("refunded_amount"), F.lit(0)).alias("refunded_amount"),
    (F.coalesce(F.col("paid_amount"), F.lit(0)) - F.coalesce(F.col("refunded_amount"), F.lit(0))).alias("net_paid_amount"),
    F.col("first_paid_at"),
    ((F.col("order_status") == "paid") & (F.coalesce(F.col("successful_payments_count"), F.lit(0)) > 0)).alias("is_confirmed"),
    F.coalesce(F.col("success_operations_count"), F.lit(0)).alias("success_operations_count"),
    F.coalesce(F.col("failed_operations_count"), F.lit(0)).alias("failed_operations_count"),
    F.coalesce(F.col("pending_operations_count"), F.lit(0)).alias("pending_operations_count"),
)

(
    df_int.write
    .format("parquet")
    .mode("overwrite")
    .partitionBy("order_date")
    .save(INT_PATH)
)

print(f"Сохранено: {INT_PATH}, строк: {df_int.count()}")
spark.stop()