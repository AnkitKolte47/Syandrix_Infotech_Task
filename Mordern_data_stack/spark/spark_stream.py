from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import *
# ==========================================
# SPARK SESSION
# ==========================================

spark = SparkSession.builder \
    .appName("KafkaSparkIceberg") \
    .master("local[*]") \
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,"
        "org.apache.spark:spark-token-provider-kafka-0-10_2.12:3.5.1,"
        "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.0"
    ) \
    .config(
        "spark.jars.repositories",
        "https://repo1.maven.org/maven2/"
    ) \
    .config(
        "spark.sql.catalog.local",
        "org.apache.iceberg.spark.SparkCatalog"
    ) \
    .config(
        "spark.sql.catalog.local.type",
        "hadoop"
    ) \
    .config(
        "spark.sql.catalog.local.warehouse",
        "/opt/project/iceberg/warehouse"
    ) \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")
# ==========================================
# SCHEMA
# ==========================================

schema = StructType([
    StructField("order_id", IntegerType(), True),
    StructField("product", StringType(), True),
    StructField("price", DoubleType(), True)
])

# ==========================================
# READ STREAM FROM KAFKA
# ==========================================

kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "orders") \
    .option("startingOffsets", "latest") \
    .load()

# ==========================================
# CONVERT JSON DATA
# ==========================================

json_df = kafka_df.selectExpr(
    "CAST(value AS STRING) as json_data"
)

parsed_df = json_df.select(
    from_json(col("json_data"), schema).alias("data")
).select("data.*")

# ==========================================
# CREATE ICEBERG DATABASE
# ==========================================

spark.sql("""
CREATE NAMESPACE IF NOT EXISTS local.db
""")

# ==========================================
# CREATE ICEBERG TABLE
# ==========================================

spark.sql("""
CREATE TABLE IF NOT EXISTS local.db.orders (
    order_id INT,
    product STRING,
    price DOUBLE
)
USING iceberg
""")

# ==========================================
# WRITE STREAM TO ICEBERG
# ==========================================

query = parsed_df.writeStream \
    .format("iceberg") \
    .outputMode("append") \
    .option(
        "checkpointLocation",
        "/opt/project/checkpoint/orders"  # <-- FIXED: Removed 'E:/Mordern_data_stack/'
    ) \
    .toTable("local.db.orders")
# This will exit instantly once the current batch finishes processing
query.awaitTermination(timeout=60)