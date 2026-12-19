
from pathlib import Path
import shutil

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "phase4_mlops/outputs"
DESTINATION = ROOT / "data/automl"

EXPECTED_ROWS = {
    "train": 6300,
    "validation": 1350,
    "test": 1350,
}

MLTABLE_TEMPLATE = """paths:
  - file: ./automl_{split}.csv
transformations:
  - read_delimited:
      delimiter: ','
      encoding: utf8
      header: all_files_same_headers
"""

print("MLTABLE ASSET PREPARATION")

for split, expected_rows in EXPECTED_ROWS.items():

    filename = f"automl_{split}.csv"
    source_file = SOURCE / filename

    df = pd.read_csv(source_file)

    assert len(df) == expected_rows
    assert "PurchaseIntent" in df.columns
    assert "ProductID" not in df.columns
    assert len(df.columns) == 8
    assert df.isna().sum().sum() == 0

    folder = DESTINATION / split
    folder.mkdir(parents=True, exist_ok=True)

    shutil.copy2(source_file, folder / filename)

    (folder / "MLTable").write_text(
        MLTABLE_TEMPLATE.format(split=split),
        encoding="utf-8",
    )

    assert set(p.name for p in folder.iterdir()) == {
        filename,
        "MLTable",
    }

    print(f"\n{split.upper()} ASSET")
    print("Rows:", len(df))
    print("Predictive features:", len(df.columns) - 1)
    print("Target: PurchaseIntent")
    print("Files:", sorted(p.name for p in folder.iterdir()))
    print("Asset validation: PASSED")

print("\nMLTABLE PREPARATION COMPLETED SUCCESSFULLY")
