
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]

SOURCE = (
    ROOT / "phase4_mlops/outputs/automl_train.csv"
)

df = pd.read_csv(SOURCE)

TARGET = "PurchaseIntent"

print("FEATURE LEAKAGE INVESTIGATION")
print("Training observations:", len(df))

print("\nMEAN VALUES BY PURCHASE INTENTION")

print(
    df.groupby(TARGET)[
        ["CustomerSatisfaction", "PurchaseFrequency"]
    ].mean().round(4)
)

for feature in [
    "CustomerSatisfaction",
    "PurchaseFrequency",
]:
    print(f"\nCLASS COUNTS BY {feature}")

    print(pd.crosstab(df[feature], df[TARGET]))

    print(f"\nCLASS PROPORTIONS BY {feature} (%)")

    print(
        (
            pd.crosstab(
                df[feature],
                df[TARGET],
                normalize="index",
            ) * 100
        ).round(2)
    )

print("\nNUMERICAL FEATURE CORRELATIONS WITH TARGET")

print(
    df.corr(numeric_only=True)[TARGET]
    .drop(TARGET)
    .sort_values(key=abs, ascending=False)
    .round(4)
)

print("\nFEATURE LEAKAGE INVESTIGATION COMPLETED")
