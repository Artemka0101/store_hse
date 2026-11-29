from pyspark.sql import SparkSession

BUCKET = "de-course"
PG_HOST = "postgres"
PG_PORT = 5432
PG_DB = "shop"
PG_USER = "student"
PG_PASSWORD = "studentpass"
MINIO_ENDPOINT = "http://minio:9000"
MINIO_USER = "minioadmin"
MINIO_PASSWORD = "minioadmin"

ORDER_ITEMS_PATH = f"s3a://{BUCKET}/raw/order_items"

jdbc = {
    "url": f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{PG_DB}",
    "user": PG_USER,
    "password": PG_PASSWORD,
    "driver": "org.postgresql.Driver"
}

# инкрементальная загрузка по окну тут невозможна, как минимум из-за того, что в таблице нет ни одной колонки с датой, то есть само окно даже 
# непонятно по какому параметру строить

query = """
    SELECT order_id
         , product_id
         , quantity
         , unit_price
         , discount_amount
    FROM public.order_items
"""

spark = (
    SparkSession.builder
    .master("spark://spark-master:7077")
    .appName("load-order-items")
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

df_order_items = (
    spark.read.format("jdbc")
    .option("query", query)
    .options(**jdbc)
    .load()
)

df_order_items.write.format("parquet").mode("overwrite").save(ORDER_ITEMS_PATH)

print(f"Сохранено: {ORDER_ITEMS_PATH}, строк: {df_order_items.count()}")
spark.stop()