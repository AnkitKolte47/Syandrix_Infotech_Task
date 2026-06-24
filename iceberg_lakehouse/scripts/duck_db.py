import duckdb

print("Starting DuckDB...")

con = duckdb.connect()

# Install + Load Iceberg extension
con.execute("INSTALL iceberg;")
con.execute("LOAD iceberg;")

# Enable metadata version guessing
con.execute("SET unsafe_enable_version_guessing = true;")

print("Extension loaded...")

query = """
SELECT *
FROM iceberg_scan(
    'E:/Iceberg_lakehouse/warehouse/db/employee'
)
"""

print("Running query...")

result = con.execute(query).fetchdf()

print("\nData from Iceberg Table:")
print(result)

print("\nCompleted Successfully!")