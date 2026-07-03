from pyspark.sql import SparkSession
from pyspark.sql.functions import sum

spark = SparkSession.builder \
    .appName("AnalyticsLayer") \
    .master("local[*]") \
    .config(
        "spark.jars.packages",
        "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.0"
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
        "E:/Mordern_data_stack/iceberg/warehouse"
    ) \
    .getOrCreate()

# Read Iceberg Table
df = spark.read.format("iceberg").load("local.db.orders")

# Analytics Aggregation
analytics_df = df.groupBy("product").agg(
    sum("price").alias("revenue")
)

# Write CSV for dbt
analytics_df.write.mode("overwrite").option(
    "header", True
).csv(
    "E:/Mordern_data_stack/dbt_project/data/product_sales"
)

print("Analytics data created successfully")