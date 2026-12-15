from pathlib import Path
import json

import pandas as pd
import random


# 1. Configure paths
ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "data/raw/consumer_electronics_sales_data.csv"
OUTPUT = ROOT / "phase4_mlops/outputs"

OUTPUT.mkdir(parents=True, exist_ok=True)

SEED = 6006
TARGET = "PurchaseIntent"

FEATURES = [
    "ProductCategory",
    "ProductBrand",
    "ProductPrice",
    "CustomerAge",
    "CustomerGender",
    "PurchaseFrequency",
    "CustomerSatisfaction",
]


# 2. Load original observations
df = pd.read_csv(SOURCE)

required = ["ProductID"] + FEATURES + [TARGET]


# 3. Data quality gates
assert set(required).issubset(df.columns), "Missing columns"
assert 0 < len(df) <= 10000, "Invalid dataset size"
assert df[required].isna().sum().sum() == 0, "Missing values"
assert df.duplicated().sum() == 0, "Duplicate rows"
assert set(df[TARGET].unique()) == {0, 1}, "Invalid labels"
assert df["CustomerSatisfaction"].between(1, 5).all()
assert (df["ProductPrice"] >= 0).all()

print("DATA QUALITY GATES: PASSED")
print("Original observations:", len(df))
print("Unique product IDs:", df["ProductID"].nunique())
print("Missing values:", df[required].isna().sum().sum())
print("Duplicate rows:", df.duplicated().sum())

print("\nORIGINAL CLASS BALANCE")
print(df[TARGET].value_counts())
print(df[TARGET].value_counts(normalize=True) * 100)

# 4. Group-aware training and validation split
product_ids = sorted(df["ProductID"].unique().tolist())

rng = random.Random(SEED)
rng.shuffle(product_ids)

validation_count = int(len(product_ids) * 0.20)

validation_ids = set(product_ids[:validation_count])
training_ids = set(product_ids[validation_count:])

train = df[df["ProductID"].isin(training_ids)].copy()

validation = df[
    df["ProductID"].isin(validation_ids)
].copy()

# 5. Verify that product groups do not overlap
overlap = set(train["ProductID"]) & set(validation["ProductID"])

assert len(overlap) == 0, "Product ID leakage detected"
assert len(train) + len(validation) == len(df)

print("\nGROUP-AWARE SPLIT")
print("Random seed:", SEED)
print("Training observations:", len(train))
print("Validation observations:", len(validation))
print("Overlapping product IDs:", len(overlap))

print("\nTRAINING CLASS BALANCE (%)")
print(train[TARGET].value_counts(normalize=True) * 100)

print("\nVALIDATION CLASS BALANCE (%)")
print(validation[TARGET].value_counts(normalize=True) * 100)


# 6. Save split membership for reproducibility
membership = pd.concat([
    train[["ProductID"]].assign(split="train"),
    validation[["ProductID"]].assign(split="validation"),
])

membership.to_csv(
    OUTPUT / "automl_split_membership.csv",
    index=False,
)


# 7. Exclude identifiers from model inputs
train_ml = train[FEATURES + [TARGET]]
validation_ml = validation[FEATURES + [TARGET]]

train_ml.to_csv(
    OUTPUT / "automl_train.csv",
    index=False,
)

validation_ml.to_csv(
    OUTPUT / "automl_validation.csv",
    index=False,
)


# 8. Save preparation metadata
metadata = {
    "source": SOURCE.name,
    "native_observations": len(df),
    "features": FEATURES,
    "target": TARGET,
    "excluded_columns": ["ProductID"],
    "split_method": "Deterministic product-group random split",
    "group_column": "ProductID",
    "random_seed": SEED,
    "training_rows": len(train),
    "validation_rows": len(validation),
    "overlapping_product_ids": len(overlap),
    "original_class_counts": df[TARGET].value_counts().to_dict(),
    "training_class_counts": train[TARGET].value_counts().to_dict(),
    "validation_class_counts": validation[TARGET].value_counts().to_dict(),
}

with open(
    OUTPUT / "automl_preparation_summary.json",
    "w",
    encoding="utf-8",
) as file:
    json.dump(metadata, file, indent=4)

print("\nMODEL INPUT COLUMNS")
print(train_ml.columns.tolist())

print("\nOUTPUT FILES")
print("automl_train.csv")
print("automl_validation.csv")
print("automl_split_membership.csv")
print("automl_preparation_summary.json")

print("\nDATA PREPARATION COMPLETED SUCCESSFULLY")