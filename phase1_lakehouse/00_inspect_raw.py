"""Inspect the unmodified Kaggle CSV using only the Python standard library.

Prints provenance facts for README.md. No pandas/numpy needed.
Run from the project root: python phase1_lakehouse\\00_inspect_raw.py
"""
import csv
import hashlib
from collections import Counter
from pathlib import Path

PATH = Path("data/raw/consumer_electronics_sales_data.csv")

sha256 = hashlib.sha256(PATH.read_bytes()).hexdigest()

with PATH.open(newline="", encoding="utf-8") as f:
    reader = csv.DictReader(f)
    columns = reader.fieldnames
    rows = list(reader)

null_counts = {c: sum(1 for r in rows if (r[c] or "").strip() == "") for c in columns}
duplicate_rows = len(rows) - len({tuple(r[c] for c in columns) for r in rows})
unique_ids = len({r["ProductID"] for r in rows})

print("File:", PATH.name)
print("Size (bytes):", PATH.stat().st_size)
print("SHA-256:", sha256)
print("Rows, columns:", (len(rows), len(columns)))
print("Columns:", columns)
print("\nEmpty-value counts per column:")
for c, n in null_counts.items():
    print(f"  {c}: {n}")
print("\nDuplicate rows:", duplicate_rows)
print("Unique ProductID:", unique_ids)
for col in ("PurchaseIntent", "ProductCategory", "ProductBrand"):
    print(f"\n{col} counts:")
    for value, n in Counter(r[col] for r in rows).most_common():
        print(f"  {value}: {n}")