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

PAYMENTS_PATH = f"s3a://{BUCKET}/raw/payments"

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
    .appName("load-payments")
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

# partitionOverwriteMode=dynamic нужно, чтобы не удалять при overwrite всю историю платежей, а перезаписывать только платежи с теми датами, которые
# входят в 3-дневное окно

if sink_has_data(PAYMENTS_PATH):
    where = f"""
        WHERE (paid_at >= '{start_date}'::timestamp
          AND paid_at <  '{load_date}'::timestamp)
           OR paid_at IS NULL
    """
else:
    where = ""

query = f"""
    SELECT payment_id
         , order_id
         , paid_at
         , payment_status
         , amount
    FROM public.payments
    {where}
"""

df_payments = (
    spark.read.format("jdbc")
    .option("query", query)
    .options(**jdbc)
    .load()
)

df_payments = df_payments.withColumn("paid_dt", F.to_date("paid_at"))

(
    df_payments.write
    .format("parquet")
    .mode("overwrite")
    .partitionBy("paid_dt")
    .save(PAYMENTS_PATH)
)

# строки с paid_at is NULL попадут в специальную партицию HIVE_DEFAULT_PARTITION - это связано с тем, что папку с именем NULL создать нельзя, поэтому
# все строки с таким значением попадают в специальную дефолтную партицию

df = spark.read.parquet(PAYMENTS_PATH)
n_total = df.count()
df_window = df.filter(
    ((F.col("paid_at") >= start_date) & (F.col("paid_at") < load_date)) | F.col("paid_at").isNull()
)
n_window = df_window.count()
n_pending = df.filter(F.col("paid_at").isNull()).count()

print(f"Всего {n_total} строк, окно [{start_date}; {load_date}) + pending = {n_window} строк, "
      f"pending: {n_pending}")

spark.stop()