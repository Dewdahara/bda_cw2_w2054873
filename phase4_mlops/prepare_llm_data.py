
"""Prepare grounded evidence for foundation model summarisation."""

import argparse
import json
from pathlib import Path

import numpy as np
import pandas as pd


ROOT = Path(__file__).resolve().parents[1]

RAW_PATH = ROOT / "data/raw/consumer_electronics_sales_data.csv"
SILVER_PATH = ROOT / "data/databricks_exports/silver_records.parquet"
OUTPUT_PATH = ROOT / "phase4_mlops/outputs/llm_source_records.json"

DEFAULT_PRODUCT_ID = "10040"
PEER_COUNT = 9


def load_and_validate():
    """Reconcile Silver business attributes with the original source."""

    raw = pd.read_csv(RAW_PATH)
    silver = pd.read_parquet(SILVER_PATH)

    raw["ProductID"] = raw["ProductID"].astype(str)
    silver["product_id"] = silver["product_id"].astype(str)

    merged = raw.merge(
        silver,
        left_on="ProductID",
        right_on="product_id",
        suffixes=("_raw", "_silver"),
        validate="one_to_one",
    )

    checks = {
        "record_count": len(raw) == len(silver) == len(merged),
        "category": merged["ProductCategory_raw"].eq(
            merged["category"]
        ).all(),
        "brand": merged["ProductBrand_raw"].eq(
            merged["ProductBrand_silver"]
        ).all(),
        "price": np.allclose(
            merged["ProductPrice_raw"],
            merged["primary_metric"],
            rtol=1e-12,
            atol=1e-9,
        ),
        "satisfaction": merged["CustomerSatisfaction_raw"].eq(
            merged["secondary_metric"]
        ).all(),
        "purchase_intention": merged["PurchaseIntent_raw"].eq(
            merged["target_label"]
        ).all(),
    }

    print("SOURCE DATA INTEGRITY VALIDATION")
    print(f"Raw records: {len(raw)}")
    print(f"Silver records: {len(silver)}")
    print(f"Matched records: {len(merged)}")
    print(f"Unique products: {silver['product_id'].nunique()}")

    for name, result in checks.items():
        print(f"{name}: {'PASS' if result else 'FAIL'}")

    if not all(checks.values()):
        raise ValueError("Raw-to-Silver reconciliation failed.")

    required = [
        "record_id",
        "product_id",
        "category",
        "ProductBrand",
        "primary_metric",
        "secondary_metric",
        "target_label",
    ]

    if silver[required].isna().any().any():
        raise ValueError("Required evidence fields contain null values.")

    if not silver["product_id"].is_unique:
        raise ValueError("Expected unique product identifiers.")

    if not silver["record_id"].is_unique:
        raise ValueError("Expected unique source record identifiers.")

    if not np.isfinite(silver["primary_metric"]).all():
        raise ValueError("Non-finite product price detected.")

    if not silver["primary_metric"].ge(0).all():
        raise ValueError("Invalid product price.")

    if not silver["secondary_metric"].isin([1, 2, 3, 4, 5]).all():
        raise ValueError("Invalid customer satisfaction score.")

    if not silver["target_label"].isin([0, 1]).all():
        raise ValueError("Invalid purchase intention label.")

    return silver


def select_records(silver, product_id):
    """Select one focal product and nine price-comparable peers."""

    selected = silver.loc[silver["product_id"] == product_id]

    if len(selected) != 1:
        raise ValueError("Expected exactly one focal product.")

    focal = selected.iloc[0]

    candidates = silver.loc[
        (silver["category"] == focal["category"])
        & (silver["ProductBrand"] == focal["ProductBrand"])
        & (silver["product_id"] != product_id)
    ].copy()

    if len(candidates) < PEER_COUNT:
        raise ValueError("Insufficient comparable products.")

    candidates["price_distance"] = (
        candidates["primary_metric"] - focal["primary_metric"]
    ).abs()

    peers = candidates.sort_values(
        ["price_distance", "product_id"]
    ).head(PEER_COUNT)

    return focal, peers, len(candidates)


def build_record(row, role):
    """Construct factual context using native source attributes."""

    price = float(row["primary_metric"])
    satisfaction = int(row["secondary_metric"])
    intention = int(row["target_label"])

    return {
        "record_id": str(row["record_id"]),
        "product_id": str(row["product_id"]),
        "role": role,
        "category": str(row["category"]),
        "brand": str(row["ProductBrand"]),
        "price": price,
        "satisfaction": satisfaction,
        "purchase_intention": intention,
        "summary_context": (
            f"Product {row['product_id']}; "
            f"category: {row['category']}; "
            f"brand: {row['ProductBrand']}; "
            f"price: {price:.2f} in original dataset units; "
            f"satisfaction: {satisfaction}/5; "
            f"purchase intention: {intention}."
        ),
    }


def build_evidence(focal, peers, candidate_count):
    """Calculate factual aggregates before invoking the LLM."""

    records = [build_record(focal, "focal")]

    records.extend(
        build_record(row, "peer")
        for _, row in peers.iterrows()
    )

    positive_count = int(peers["target_label"].sum())

    return {
        "source": str(SILVER_PATH.relative_to(ROOT).as_posix()),
        "source_validation": "Raw-to-Silver reconciliation passed",
        "selected_product_id": str(focal["product_id"]),
        "record_count": len(records),
        "selection_method": (
            "One focal product and nine distinct products "
            "from the same category and brand, selected by "
            "ascending absolute price difference and product ID."
        ),
        "dataset_limitation": (
            "Each product ID has one original observation. "
            "Peer records are not repeated observations "
            "of the selected product."
        ),
        "candidate_peer_count": candidate_count,
        "records": records,
        "peer_aggregates": {
            "peer_count": len(peers),
            "mean_price": round(
                float(peers["primary_metric"].mean()), 2
            ),
            "mean_satisfaction": round(
                float(peers["secondary_metric"].mean()), 2
            ),
            "positive_purchase_intention_count": positive_count,
            "positive_purchase_intention_rate_pct": round(
                positive_count / len(peers) * 100, 2
            ),
        },
        "field_notes": {
            "price": "Original dataset units",
            "satisfaction": "Ordinal score from 1 to 5",
            "purchase_intention": "Binary label: 0 or 1",
            "summary_context": "Derived from native source fields",
            "aggregates": "Calculated from the nine selected peers",
        },
    }


def main():
    parser = argparse.ArgumentParser(
        description="Prepare source-derived LLM evidence."
    )

    parser.add_argument(
        "--product-id",
        default=DEFAULT_PRODUCT_ID,
        help="Focal product identifier",
    )

    args = parser.parse_args()

    silver = load_and_validate()

    focal, peers, candidate_count = select_records(
        silver, args.product_id
    )

    evidence = build_evidence(focal, peers, candidate_count)

    OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)

    with OUTPUT_PATH.open("w", encoding="utf-8") as file:
        json.dump(evidence, file, indent=2, allow_nan=False)

    print("\nSOURCE-DERIVED EVIDENCE")
    print(f"Selected product: {args.product_id}")
    print(f"Category: {focal['category']}")
    print(f"Brand: {focal['ProductBrand']}")
    print(f"Available peers: {candidate_count}")
    print(f"Evidence records: {evidence['record_count']}")

    print("\nSELECTED RECORDS")

    for record in evidence["records"]:
        print(f"{record['role']}: {record['summary_context']}")

    print("\nPEER AGGREGATES")
    print(json.dumps(evidence["peer_aggregates"], indent=2))

    print(f"\nEvidence saved: {OUTPUT_PATH.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
