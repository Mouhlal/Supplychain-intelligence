
from pathlib import Path
import pandas as pd

# Dataset directory
DATA_DIR = Path(__file__).resolve().parents[1] / "data" / "raw"

# Find all CSV files
csv_files = sorted(DATA_DIR.glob("*.csv"))

if not csv_files:
    raise FileNotFoundError("No CSV files found in data/raw")

print("=" * 60)
print("SUPPLYCHAIN - DATA DISCOVERY")
print("=" * 60)

summary = []

for file in csv_files:

    df = pd.read_csv(file)

    summary.append({
        "dataset": file.stem,
        "rows": df.shape[0],
        "columns": df.shape[1],
        "missing_values": df.isnull().sum().sum(),
        "duplicates": df.duplicated().sum(),
        "size_mb": round(file.stat().st_size / 1024**2, 2)
    })

summary_df = pd.DataFrame(summary)

print(summary_df.to_string(index=False))

print("\nTotal files:", len(csv_files))
print("Total rows:", summary_df["rows"].sum())
print("Total size (MiB):", summary_df["size_mb"].sum())
