from pathlib import Path
import pandas as pd
import json

# Project paths
ROOT = Path(__file__).resolve().parents[1]

SILVER = (
    ROOT / "data" / "databricks_exports"
    / "silver_records.parquet"
)

OUTPUT = ROOT / "phase3_serving" / "outputs"
OUTPUT.mkdir(parents=True, exist_ok=True)

# Validate source file
if not SILVER.exists():
    raise FileNotFoundError(f"Source file not found: {SILVER}")

# Load cleaned Databricks Phase 1 data
df = pd.read_parquet(SILVER)

print("=" * 65)
print("PHASE 3.1 - COSMOS DB DATA PROFILING")
print("=" * 65)

print(f"Source file: {SILVER}")
print("Source platform: Azure Databricks Silver")
print(f"Total Silver records: {len(df):,}")

required = [
    "product_id",
    "category",
    "primary_metric",
    "secondary_metric",
    "target_label"
]

print("\nRequired field validation:")

for col in required:
    print(f"{col}: {'PASS' if col in df.columns else 'MISSING'}")

missing = set(required) - set(df.columns)

if missing:
    raise ValueError(f"Missing columns: {missing}")

print("\nMissing values:")
print(df[required].isna().sum().to_string())

# Validate source records
assert len(df) == 9000
assert df["product_id"].is_unique
assert df["category"].nunique() == 5
assert not df[required].isna().any().any()

print("\nSource validation: All checks passed")

print("\nPARTITION KEY COMPARISON")

for key in ["product_id", "category"]:
    counts = df[key].value_counts()

    print(f"\nPartition key: /{key}")
    print(f"Distinct values: {counts.size:,}")
    print(f"Minimum records per key: {counts.min()}")
    print(f"Maximum records per key: {counts.max()}")
    print(f"Mean records per key: {counts.mean():.2f}")
    print(f"Largest key share: {counts.max() / len(df):.2%}")

    print("\nTop 10 partition key values:")
    print(counts.head(10).to_string())

print("\nDATA PROFILING COMPLETED")

# Ensure deterministic ordering before sampling
df = df.sort_values("product_id").reset_index(drop=True)

# Prepare reproducible Cosmos DB document sample
sample = df.sample(
    n=1000,
    random_state=6006
).copy()

documents = sample[required].copy()

documents["product_id"] = documents["product_id"].astype(str)
documents["id"] = documents["product_id"]

documents = documents[
    [
        "id",
        "product_id",
        "category",
        "primary_metric",
        "secondary_metric",
        "target_label"
    ]
]

# Validate documents before ingestion
assert len(documents) == 1000
assert documents["id"].is_unique
assert documents["product_id"].is_unique
assert not documents.isna().any().any()

records = documents.to_dict(orient="records")

# Export Databricks-compatible JSON for Cosmos DB
output_file = OUTPUT / "cosmos_documents_databricks.json"

with open(output_file, "w", encoding="utf-8") as f:
    json.dump(records, f, indent=2, allow_nan=False)

# Analyse final document partition distribution
profile = []

for key in ["product_id", "category"]:
    counts = documents[key].value_counts()

    profile.append({
        "partition_key": f"/{key}",
        "total_documents": len(documents),
        "cardinality": counts.size,
        "min_documents": counts.min(),
        "max_documents": counts.max(),
        "mean_documents": counts.mean(),
        "largest_key_share_pct":
            counts.max() / len(documents) * 100
    })

profile_df = pd.DataFrame(profile)

profile_file = OUTPUT / "partition_key_analysis_databricks.csv"

profile_df.to_csv(
    profile_file,
    index=False
)

print("\n" + "=" * 65)
print("COSMOS DB DOCUMENT PREPARATION")
print("=" * 65)

print("Source platform: Azure Databricks Silver")
print(f"Source file: {SILVER}")
print(f"Source records: {len(df):,}")
print(f"Selected documents: {len(documents):,}")
print("Random seed: 6006")
print(f"Unique document IDs: {documents['id'].nunique():,}")
print(f"Missing values: {documents.isna().sum().sum()}")

print("\nFinal partition key comparison:")
print(profile_df.to_string(index=False))

print("\nCategory distribution:")
print(documents["category"].value_counts().to_string())

print("\nExample Cosmos DB document:")
print(json.dumps(records[0], indent=2))

print("\nGenerated files:")
print(output_file)
print(profile_file)

print("\nValidation: All checks passed")
print("DOCUMENT PREPARATION SUCCESSFUL")