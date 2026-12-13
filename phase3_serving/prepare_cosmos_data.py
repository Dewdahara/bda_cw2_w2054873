
from pathlib import Path
import pandas as pd

# Project paths
ROOT = Path(__file__).resolve().parents[1]
SILVER = ROOT / "data" / "exports" / "silver_records.parquet"

# Load cleaned Phase 1 data
df = pd.read_parquet(SILVER)

print("=" * 65)
print("PHASE 3.1 - COSMOS DB DATA PROFILING")
print("=" * 65)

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

# Prepare reproducible Cosmos DB document sample
import json

OUTPUT = ROOT / "phase3_serving" / "outputs"
OUTPUT.mkdir(parents=True, exist_ok=True)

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

# Export JSON for Cosmos DB
output_file = OUTPUT / "cosmos_documents.json"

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

profile_df.to_csv(
    OUTPUT / "partition_key_analysis.csv",
    index=False
)

print("\n" + "=" * 65)
print("COSMOS DB DOCUMENT PREPARATION")
print("=" * 65)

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
print(OUTPUT / "partition_key_analysis.csv")

print("\nDOCUMENT PREPARATION SUCCESSFUL")
