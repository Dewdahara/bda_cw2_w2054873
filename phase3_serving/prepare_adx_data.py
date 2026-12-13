
from pathlib import Path
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "data/exports/silver_records.parquet"
OUTPUT = ROOT / "phase3_serving/outputs"

OUTPUT.mkdir(parents=True, exist_ok=True)

# Load cleaned original records from Phase 1
df = pd.read_parquet(SOURCE)

# Select fields required for ADX analytical queries
columns = [
    "record_id",
    "product_id",
    "category",
    "ProductBrand",
    "primary_metric",
    "secondary_metric",
    "target_label",
    "event_timestamp",
    "summary_context",
    "generated_fields"
]

adx_df = df[columns].copy()

# Format existing simulated timestamps for ADX
adx_df["event_timestamp"] = pd.to_datetime(
    adx_df["event_timestamp"], utc=True
).dt.strftime("%Y-%m-%dT%H:%M:%SZ")

# Validate record count and required fields
assert len(adx_df) == len(df)
assert adx_df["record_id"].is_unique
assert not adx_df[columns].isna().any().any()

# Export CSV for Azure Data Explorer
output_file = OUTPUT / "adx_electronics_events.csv"
adx_df.to_csv(output_file, index=False)

print("ADX DATA PREPARATION COMPLETED")
print("-" * 50)
print(f"Source records: {len(df)}")
print(f"Exported records: {len(adx_df)}")
print(f"Unique record IDs: {adx_df['record_id'].nunique()}")
print(f"Categories: {adx_df['category'].nunique()}")
print("Timestamp origin: Simulated in Phase 1")
print("Text origin: Derived summary_context from Phase 1")
print(f"Output file: {output_file}")
