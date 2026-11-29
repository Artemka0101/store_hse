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

CUSTOMERS_PATH = f"s3a://{BUCKET}/raw/customers"

jdbc = {
    "url": f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{PG_DB}",
    "user": PG_USER,
    "password": PG_PASSWORD,
    "driver": "org.postgresql.Driver"
}

query = """
    SELECT customer_id, registered_at, city, acquisition_channel
    FROM public.customers
"""

# where не нужен, потому что справочник маленький и мы просто каждый раз читаем его целиком и перезаписываем всё заново

# партиционирование также не нужно, потому что таблица маленькая и мы каждый раз делаем полный overwrite

# условие "данные меняются до 3 дней" тут не применяется, потому что оно нам нужно для такой загрузки, когда мы хотим добавить в таблицу строки, которые 
# появились недавно, но перечитывать таблицу целиком не хочется, потому что она большая. а в нашем случае таблица просто слишком маленькая для использования 
# такого подхода

# проверка sink_has_data не нужна, потому что идемпотентность и так обеспечивает mode("overwrite")

spark = (
    SparkSession.builder
    .master("spark://spark-master:7077")
    .appName("load-customers")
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

df_customers = (
    spark.read.format("jdbc")
    .option("query", query)
    .options(**jdbc)
    .load()
)

df_customers.write.format("parquet").mode("overwrite").save(CUSTOMERS_PATH)

print(f"Сохранено: {CUSTOMERS_PATH}, строк: {df_customers.count()}")
spark.stop()