
from pathlib import Path
import json
import random

import pandas as pd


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


# 4. Group-aware training, validation and test split
product_ids = sorted(df["ProductID"].unique().tolist())

rng = random.Random(SEED)
rng.shuffle(product_ids)

test_count = int(len(product_ids) * 0.15)
validation_count = int(len(product_ids) * 0.15)

test_ids = set(product_ids[:test_count])

validation_ids = set(
    product_ids[test_count:test_count + validation_count]
)

training_ids = set(
    product_ids[test_count + validation_count:]
)

train = df[df["ProductID"].isin(training_ids)].copy()
validation = df[df["ProductID"].isin(validation_ids)].copy()
test = df[df["ProductID"].isin(test_ids)].copy()


# 5. Verify group separation and completeness
train_validation_overlap = training_ids & validation_ids
train_test_overlap = training_ids & test_ids
validation_test_overlap = validation_ids & test_ids

assert not train_validation_overlap, "Training-validation leakage"
assert not train_test_overlap, "Training-test leakage"
assert not validation_test_overlap, "Validation-test leakage"

assert len(train) + len(validation) + len(test) == len(df)

splits = {
    "train": train,
    "validation": validation,
    "test": test,
}

print("\nGROUP-AWARE SPLIT")
print("Random seed:", SEED)
print("Training observations:", len(train))
print("Validation observations:", len(validation))
print("Testing observations:", len(test))

print("\nPRODUCT ID OVERLAP CHECKS")
print("Training vs validation:", len(train_validation_overlap))
print("Training vs testing:", len(train_test_overlap))
print("Validation vs testing:", len(validation_test_overlap))

print("GROUP SEPARATION: PASSED")

for name, subset in splits.items():
    assert set(subset[TARGET].unique()) == {0, 1}

    print(f"\n{name.upper()} CLASS BALANCE")
    print(subset[TARGET].value_counts())
    print(
        (subset[TARGET].value_counts(normalize=True) * 100)
        .round(2)
    )


# 6. Save split membership
membership = pd.concat([
    subset[["ProductID"]].assign(split=name)
    for name, subset in splits.items()
])

membership.to_csv(
    OUTPUT / "automl_split_membership.csv",
    index=False,
)


# 7. Save model-ready datasets without identifiers
for name, subset in splits.items():
    model_data = subset[FEATURES + [TARGET]]

    model_data.to_csv(
        OUTPUT / f"automl_{name}.csv",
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
    "test_rows": len(test),
    "split_ratios": {
        "train": 0.70,
        "validation": 0.15,
        "test": 0.15,
    },
    "product_id_overlap": {
        "train_validation": len(train_validation_overlap),
        "train_test": len(train_test_overlap),
        "validation_test": len(validation_test_overlap),
    },
    "original_class_counts": df[TARGET].value_counts().to_dict(),
    "training_class_counts": train[TARGET].value_counts().to_dict(),
    "validation_class_counts": validation[TARGET].value_counts().to_dict(),
    "test_class_counts": test[TARGET].value_counts().to_dict(),
    "test_usage": "Final evaluation after champion selection",
}

with open(
    OUTPUT / "automl_preparation_summary.json",
    "w",
    encoding="utf-8",
) as file:
    json.dump(metadata, file, indent=4)

print("\nPREDICTIVE FEATURES")
print(FEATURES)

print("\nTARGET VARIABLE")
print(TARGET)

print("\nEXCLUDED IDENTIFIER")
print("ProductID")

print("\nOUTPUT FILES")
print("automl_train.csv")
print("automl_validation.csv")
print("automl_test.csv")
print("automl_split_membership.csv")
print("automl_preparation_summary.json")

print("\nDATA PREPARATION COMPLETED SUCCESSFULLY")
