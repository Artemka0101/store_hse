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

EVENTS_PATH = f"s3a://{BUCKET}/raw/events"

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
    .appName("load-events")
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

if sink_has_data(EVENTS_PATH):
    where = f"""
        WHERE event_time >= '{start_date}'::timestamp
          AND event_time <  '{load_date}'::timestamp
    """
else:
    where = ""

query = f"""
    SELECT event_id
         , customer_id
         , event_time
         , event_type
         , product_id
         , session_id
    FROM public.events
    {where}
"""

df_events = (
    spark.read.format("jdbc")
    .option("query", query)
    .options(**jdbc)
    .load()
)

df_events = df_events.withColumn("event_dt", F.to_date("event_time"))

(
    df_events.write
    .format("parquet")
    .mode("overwrite")
    .partitionBy("event_dt")
    .save(EVENTS_PATH)
)

df = spark.read.parquet(EVENTS_PATH)
n_total = df.count()
df_window = df.filter(
    (F.col("event_dt") >= start_date) & (F.col("event_dt") < load_date)
)
n_window = df_window.count()
n_outside = n_total - n_window

print(f"Всего {n_total} строк (вне окна от прошлых запусков: {n_outside}), "
      f"окно [{start_date}; {load_date}) = {n_window} строк")

spark.stop()