from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("Iceberg Demo") \
    .master("local[*]") \
    .config(
        "spark.jars",
        r"C:\Users\nikit\.ivy2\jars\org.apache.iceberg_iceberg-spark-runtime-3.5_2.12-1.5.0.jar"
    ) \
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
    .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog") \
    .config("spark.sql.catalog.local.type", "hadoop") \
    .config("spark.sql.catalog.local.warehouse", r"E:\Iceberg_lakehouse\warehouse") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")  # hides all WARN noise

data = [
    (1, "Ankit", "Mumbai", 50000), (2, "Rahul", "Pune", 60000),
    (3, "Aman", "Mumbai", 70000), (4, "Neha", "Delhi", 80000),
    (5, "Priya", "Pune", 90000), (6, "Rohit", "Bangalore", 55000),
    (7, "Sneha", "Hyderabad", 72000), (8, "Karan", "Chennai", 65000),
    (9, "Pooja", "Kolkata", 48000), (10, "Vikas", "Ahmedabad", 75000),
    (11, "Meena", "Jaipur", 68000), (12, "Arjun", "Surat", 53000),
    (13, "Simran", "Lucknow", 81000), (14, "Deepak", "Nagpur", 62000),
    (15, "Ritika", "Indore", 77000), (16, "Manish", "Bhopal", 59000),
    (17, "Kavita", "Patna", 83000), (18, "Nitin", "Chandigarh", 71000),
    (19, "Ayesha", "Goa", 67000), (20, "Saurabh", "Noida", 74000),
    (21, "Divya", "Gurgaon", 86000), (22, "Harsh", "Thane", 61000),
    (23, "Tanvi", "Nashik", 69000), (24, "Yash", "Aurangabad", 58000),
    (25, "Komal", "Vadodara", 79000)
]

columns = ["id", "name", "city", "salary"]
df = spark.createDataFrame(data, columns)

spark.sql("CREATE NAMESPACE IF NOT EXISTS local.db")
df.writeTo("local.db.employee").partitionedBy("city").createOrReplace()

print("\n===== Employees in Mumbai =====")
spark.sql("SELECT * FROM local.db.employee WHERE city='Mumbai'").show(truncate=False)

print("\n===== All Employees =====")
spark.read.table("local.db.employee").show(25, truncate=False)

spark.stop()