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

PRODUCT_CATEGORIES_PATH = f"s3a://{BUCKET}/raw/product_categories"

jdbc = {
    "url": f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{PG_DB}",
    "user": PG_USER,
    "password": PG_PASSWORD,
    "driver": "org.postgresql.Driver"
}

query = """
    SELECT category_id
         , parent_category_id
         , category_name
    FROM public.product_categories
"""

spark = (
    SparkSession.builder
    .master("spark://spark-master:7077")
    .appName("load-product-categories")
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

df_product_categories = (
    spark.read.format("jdbc")
    .option("query", query)
    .options(**jdbc)
    .load()
)

df_product_categories.write.format("parquet").mode("overwrite").save(PRODUCT_CATEGORIES_PATH)

print(f"Сохранено: {PRODUCT_CATEGORIES_PATH}, строк: {df_product_categories.count()}")
spark.stop()