from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from datetime import datetime, timedelta
import argparse

BUCKET = "de-course"
PG_HOST = "postgres"
PG_PORT = 5432
PG_DB = "shop"
PG_USER = "student"
PG_PASSWORD = "studentpass"
MINIO_ENDPOINT = "http://minio:9000"
MINIO_USER = "minioadmin"
MINIO_PASSWORD = "minioadmin"

ORDERS_PATH = f"s3a://{BUCKET}/raw/orders"

jdbc = {
    "url": f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{PG_DB}",
    "user": PG_USER,
    "password": PG_PASSWORD,
    "driver": "org.postgresql.Driver"
}

def sink_has_data(path):
    try:
        return spark.read.parquet(path).limit(1).count() > 0
    except Exception:
        return False


parser = argparse.ArgumentParser()
parser.add_argument("--load-date", required=True)
args = parser.parse_args()

load_date = datetime.strptime(args.load_date, "%Y-%m-%d").date()
start_date = load_date - timedelta(days=3)

spark = (
    SparkSession.builder
    .master("spark://spark-master:7077")
    .appName("load-orders")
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

# partitionOverwriteMode=dynamiс нужен, потому что мы используем mode("overwrite"), но не хотим удалить всю историю заказов
# мы хотим лишь перезаписать данные за последние 3 дня, а остальные партиции оставить как есть

if sink_has_data(ORDERS_PATH):
    where = f"""
        WHERE order_created_at >= '{start_date}'::timestamp
          AND order_created_at <  '{load_date}'::timestamp
    """
else:
    where = ""

query = f"""
    SELECT order_id
         , customer_id
         , order_created_at
         , status
         , total_amount
    FROM public.orders
    {where}
"""

df_orders = (
    spark.read.format("jdbc")
    .option("query", query)
    .options(**jdbc)
    .load()
)

df_orders = df_orders.withColumn("order_created_dt", F.to_date("order_created_at"))

(
    df_orders.write
    .format("parquet")
    .mode("overwrite")
    .partitionBy("order_created_dt")
    .save(ORDERS_PATH)
)

df = spark.read.parquet(ORDERS_PATH)
n_total = df.count()
df_window = df.filter(
    (F.col("order_created_dt") >= start_date) & (F.col("order_created_dt") < load_date)
)
n_window = df_window.count()
n_outside = n_total - n_window

print(f"Всего {n_total} строк (вне окна от прошлых запусков: {n_outside}), "
      f"окно [{start_date}; {load_date}) = {n_window} строк")

spark.stop()