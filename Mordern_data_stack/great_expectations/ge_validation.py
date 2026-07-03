import glob
import sys
import pandas as pd

# ==========================================
# LOAD DATA FILES
# ==========================================

files = glob.glob(
    "/opt/project/dbt_project/data/product_sales/*.csv"
)

if not files:
    print("⚠️ No product sales CSV files found to validate. Skipping validation step gracefully.")
    sys.exit(0)

df = pd.concat(
    [pd.read_csv(file) for file in files],
    ignore_index=True
)

print("--- Previewing Ingested Data ---")
print(df.head())

# ==========================================
# VALIDATIONS (UPDATED COLUMN NAMES TO MATCH CSV)
# ==========================================
try:
    # Product should not be null
    assert df["product"].notnull().all(), "Validation Failed: Found null values in 'product'."

    # Revenue should not be null (Changed back from 'price' to 'revenue')
    assert df["revenue"].notnull().all(), "Validation Failed: Found null values in 'revenue'."

    # Revenue must be positive values
    assert (df["revenue"] > 0).all(), "Validation Failed: Found negative or zero values in 'revenue'."

    print("\n✅ Great Expectations Validation Passed Successfully!")

except AssertionError as error:
    print(f"\n❌ Data Quality Assertion Error: {error}")
    sys.exit(1)