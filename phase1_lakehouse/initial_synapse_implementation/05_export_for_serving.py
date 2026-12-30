# Phase 1 -> Phase 3 hand-off: export small copies of the lakehouse data
# Runs in an Azure Synapse notebook attached to "sparksmall" (Spark 3.5).
# Each "# %%" block is one notebook cell. Run after 02_silver_gold.
#
# Why: after the Spark pool is deleted, later phases still need the data:
#   - silver_records.jsonl  -> ADX ingestion (3.2) and Cosmos DB upload (3.1)
#   - silver_records.parquet, gold_*.parquet -> Streamlit fallback (3.3)
# Each export is a single named file under gold/exports/ (read-only copies;
# the Delta tables stay the source of truth).

# %% Cell 1: configuration
from pyspark.sql import functions as F

spark.conf.set("spark.sql.session.timeZone", "UTC")

STORAGE_ACCOUNT = "stbdacw2dahara"


def lake(container, path):
    return f"abfss://{container}@{STORAGE_ACCOUNT}.dfs.core.windows.net/{path}"


SILVER_PATH = lake("silver", "delta/consumer_electronics_clean")
GOLD_PRODUCT_PATH = lake("gold", "delta/product_metrics")
GOLD_CATEGORY_PATH = lake("gold", "delta/category_metrics")
EXPORT_DIR = lake("gold", "exports")

# Contract columns, the generated-field label, and the native Kaggle fields.
# Long repeated audit text (source_file, source_provenance, generation_rule)
# stays in Delta and is documented in the README instead.
EXPORT_COLUMNS = [
    "record_id", "product_id", "category", "primary_metric", "secondary_metric",
    "target_label", "event_timestamp", "summary_context", "scd_value",
    "generated_fields",
    "ProductID", "ProductBrand", "ProductPrice", "CustomerAge", "CustomerGender",
    "PurchaseFrequency", "CustomerSatisfaction", "PurchaseIntent",
    "source_row_number",
]


def write_single_file(df, fmt, file_name, **options):
    """Write df as one file named file_name in EXPORT_DIR (Spark writes a folder
    of part files, so write to a temp folder and move the single part file)."""
    tmp_dir = f"{EXPORT_DIR}/_tmp_{file_name}"
    final_path = f"{EXPORT_DIR}/{file_name}"
    df.coalesce(1).write.mode("overwrite").format(fmt).options(**options).save(tmp_dir)
    part = [f.path for f in mssparkutils.fs.ls(tmp_dir) if f.name.startswith("part-")][0]
    try:
        mssparkutils.fs.rm(final_path)  # remove an older export, if any
    except Exception:
        pass  # first run: nothing to remove
    mssparkutils.fs.mv(part, final_path, True)  # True = create parent folder
    mssparkutils.fs.rm(tmp_dir, True)
    return final_path


# %% Cell 2: write the exports
silver = (
    spark.read.format("delta").load(SILVER_PATH)
    .select(*EXPORT_COLUMNS)
    .orderBy("source_row_number")
)

written = [
    write_single_file(
        silver, "json", "silver_records.jsonl",
        timestampFormat="yyyy-MM-dd'T'HH:mm:ss'Z'",  # ISO 8601 UTC for ADX/Cosmos
    ),
    write_single_file(silver, "parquet", "silver_records.parquet"),
    write_single_file(
        spark.read.format("delta").load(GOLD_PRODUCT_PATH).orderBy("category", "product_id"),
        "parquet", "gold_product_metrics.parquet",
    ),
    write_single_file(
        spark.read.format("delta").load(GOLD_CATEGORY_PATH).orderBy("category"),
        "parquet", "gold_category_metrics.parquet",
    ),
]
for path in written:
    print("Wrote", path)

# %% Cell 3: verify the exports by reading them back
checks = [
    ("silver_records.jsonl", spark.read.json(f"{EXPORT_DIR}/silver_records.jsonl"), 9000),
    ("silver_records.parquet", spark.read.parquet(f"{EXPORT_DIR}/silver_records.parquet"), 9000),
    ("gold_product_metrics.parquet",
     spark.read.parquet(f"{EXPORT_DIR}/gold_product_metrics.parquet"), 9000),
    ("gold_category_metrics.parquet",
     spark.read.parquet(f"{EXPORT_DIR}/gold_category_metrics.parquet"), 5),
]
for name, df, expected in checks:
    n = df.count()
    print(f"{name:32s} rows {n:5d}  expected {expected}")
    assert n == expected, f"{name}: row count mismatch"

print("\nFiles in gold/exports:")
for f in mssparkutils.fs.ls(EXPORT_DIR):
    print(f"  {f.name:32s} {f.size / 1024:8.1f} KB")

print("\nFirst JSON line:")
print(spark.read.text(f"{EXPORT_DIR}/silver_records.jsonl").first()[0])
