from pyspark.sql import SparkSession
import pandas as pd
import time

start_time = time.time()

spark = SparkSession.builder \
    .appName("LineageDemo") \
    .config(
        "spark.jars.packages",
        "io.openlineage:openlineage-spark_2.12:1.39.0"
    ) \
    .config(
        "spark.extraListeners",
        "io.openlineage.spark.agent.OpenLineageSparkListener"
    ) \
    .config(
        "spark.openlineage.transport.type",
        "http"
    ) \
    .config(
        "spark.openlineage.transport.url",
        "http://localhost:5000/api/v1/lineage"
    ) \
    .getOrCreate()

df = spark.read.csv(
    "data/customers.csv",
    header=True,
    inferSchema=True
)

rows_processed = df.count()

error_rows = df.filter(
    "salary IS NULL"
).count()

clean_df = df.dropna()

clean_df.write.mode("overwrite").parquet(
    "output/customers_cleaned"
)

end_time = time.time()

processing_time = end_time - start_time

metrics = {
    "rows_processed": rows_processed,
    "error_rows": error_rows,
    "processing_time": processing_time
}

metrics_df = pd.DataFrame([metrics])

metrics_df.to_csv(
    "pipeline_metrics.csv",
    mode="a",
    header=False,
    index=False
)

print(metrics)

spark.stop()