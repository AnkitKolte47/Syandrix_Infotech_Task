import pandas as pd
import matplotlib.pyplot as plt

df = pd.read_csv(
    "pipeline_metrics.csv",
    names=[
        "rows_processed",
        "error_rows",
        "processing_time"
    ]
)

plt.figure(figsize=(10,5))

plt.plot(df["rows_processed"])

plt.title("Rows Processed Per Run")

plt.xlabel("Run Number")

plt.ylabel("Rows")

plt.show()