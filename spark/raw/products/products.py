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

PRODUCTS_PATH = f"s3a://{BUCKET}/raw/products"

jdbc = {
    "url": f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{PG_DB}",
    "user": PG_USER,
    "password": PG_PASSWORD,
    "driver": "org.postgresql.Driver"
}

query = """
    SELECT product_id
         , category
         , brand
         , product_name
    FROM public.products
"""

spark = (
    SparkSession.builder
    .master("spark://spark-master:7077")
    .appName("load-products")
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

df_products = (
    spark.read.format("jdbc")
    .option("query", query)
    .options(**jdbc)
    .load()
)

df_products.write.format("parquet").mode("overwrite").save(PRODUCTS_PATH)

print(f"Сохранено: {PRODUCTS_PATH}, строк: {df_products.count()}")
spark.stop()