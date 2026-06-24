from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

from pyspark.sql import SparkSession

from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("KafkaStreaming") \
    .master("local[*]") \
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,"
        "io.delta:delta-spark_2.12:3.2.0"
    ) \
    .config(
        "spark.sql.extensions",
        "io.delta.sql.DeltaSparkSessionExtension"
    ) \
    .config(
        "spark.sql.catalog.spark_catalog",
        "org.apache.spark.sql.delta.catalog.DeltaCatalog"
    ) \
    .getOrCreate()


spark.sparkContext.setLogLevel("ERROR")

# Read stream from Kafka
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "employee-topic") \
    .option("startingOffsets", "earliest") \
    .load()

# Convert binary to string
json_df = df.selectExpr("CAST(value AS STRING)")

schema = StructType([
    StructField("id", IntegerType()),
    StructField("name", StringType()),
    StructField("city", StringType()),
    StructField("salary", IntegerType())
])

parsed_df = json_df.select(
    from_json(col("value"), schema).alias("data")
).select("data.*")

# Show streaming data
console_query = parsed_df.writeStream \
    .format("console") \
    .outputMode("append") \
    .start()

# Write to Delta table
delta_query = parsed_df.writeStream \
    .format("delta") \
    .outputMode("append") \
    .option("checkpointLocation", "checkpoints/employee") \
    .start("warehouse/employee")

console_query.awaitTermination()
delta_query.awaitTermination()