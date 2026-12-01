# Phase 1.2 SCD Type 2: Dim_ProductState (product_id, scd_value = electronics price)
# Runs in an Azure Synapse notebook attached to "sparksmall" (Spark 3.5).
# Each "# %%" block is one notebook cell. Run 02_silver_gold first.
#
# The Kaggle data itself is never changed. Price changes come from a synthetic,
# deterministic change batch (no randomness), stored separately and labelled
# is_synthetic = true.

# %% Cell 1: configuration
from delta.tables import DeltaTable
from pyspark.sql import Window
from pyspark.sql import functions as F

spark.conf.set("spark.sql.session.timeZone", "UTC")

STORAGE_ACCOUNT = "stbdacw2dahara"


def lake(container, path):
    return f"abfss://{container}@{STORAGE_ACCOUNT}.dfs.core.windows.net/{path}"


SILVER_PATH = lake("silver", "delta/consumer_electronics_clean")
DIM_PATH = lake("gold", "delta/dim_product_state")

CHANGE_BATCH_ID = "price_change_001"
CHANGE_BATCH_PATH = lake("silver", f"delta/scd_change_batches/{CHANGE_BATCH_ID}")
CHANGE_BATCH_SIZE = 500
# After every generated event_timestamp (the last is 2026-02-01 07:55 UTC)
CHANGE_EFFECTIVE_FROM = "2026-03-01 00:00:00"
CHANGE_RULE = (
    "Take the first 500 products by numeric ProductID and number them r = 1..500. "
    "pct = (r % 11) - 5, giving -5% to +5%. New price = round(base price * (1 + pct/100), 2). "
    "When pct = 0 the price is left exactly as it is, to test that unchanged rows are skipped."
)

# Business-key rule: one current state per product_id. If a product_id appeared in
# more than one Silver row, the row latest in source order would win. (Silver
# showed every product_id is unique, so this rule doesn't change anything here.)
latest_per_product = Window.partitionBy("product_id").orderBy(F.col("source_row_number").desc())
base = (
    spark.read.format("delta").load(SILVER_PATH)
    .withColumn("rn", F.row_number().over(latest_per_product))
    .filter("rn = 1")
    .drop("rn")
)

# %% Cell 2: initial load of Dim_ProductState (one current version per product)
initial = base.select(
    "product_id",
    "category",
    F.col("ProductBrand").alias("product_brand"),
    "scd_value",
    F.col("event_timestamp").alias("valid_from"),  # generated time, see Silver
    F.lit(None).cast("timestamp").alias("valid_to"),
    F.lit(True).alias("is_current"),
    F.lit("initial_load_from_silver").alias("change_source"),
)
(
    initial.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(DIM_PATH)
)
dim_start = spark.read.format("delta").load(DIM_PATH)
print("Initial rows:", dim_start.count(),
      "| current rows:", dim_start.filter("is_current").count())

# %% Cell 3: build the synthetic change batch from the base data
by_numeric_id = Window.orderBy(F.col("ProductID").asc())
ranked = (
    base.withColumn("change_rank", F.row_number().over(by_numeric_id))
    .filter(F.col("change_rank") <= CHANGE_BATCH_SIZE)
    .withColumn("pct_change", (F.col("change_rank") % 11) - 5)
)
change_batch = ranked.select(
    "product_id",
    "category",
    F.col("ProductBrand").alias("product_brand"),
    F.when(F.col("pct_change") == 0, F.col("scd_value"))
    .otherwise(F.round(F.col("scd_value") * (1 + F.col("pct_change") / 100), 2))
    .alias("scd_value"),
    F.col("scd_value").alias("base_scd_value"),
    "pct_change",
    "change_rank",
    F.to_timestamp(F.lit(CHANGE_EFFECTIVE_FROM)).alias("effective_from"),
    F.lit(CHANGE_BATCH_ID).alias("change_batch_id"),
    F.lit(True).alias("is_synthetic"),
    F.lit(CHANGE_RULE).alias("change_rule"),
)
(
    change_batch.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(CHANGE_BATCH_PATH)
)
change_batch = spark.read.format("delta").load(CHANGE_BATCH_PATH)
print("Change batch rows:", change_batch.count(),
      "| distinct products:", change_batch.select("product_id").distinct().count(),
      "| price unchanged (pct 0):", change_batch.filter("pct_change = 0").count())
change_batch.orderBy("change_rank").select(
    "change_rank", "product_id", "base_scd_value", "pct_change", "scd_value"
).show(6, truncate=False)

# Sample products for before/after evidence: ranks 1 and 2 change, rank 5 doesn't
sample_ids = [
    r.product_id for r in
    change_batch.filter(F.col("change_rank").isin(1, 2, 5)).select("product_id").collect()
]
print("Sample product_ids:", sample_ids)

# %% Cell 4: BEFORE snapshot
spark.read.format("delta").load(DIM_PATH) \
    .filter(F.col("product_id").isin(sample_ids)) \
    .orderBy("product_id", "valid_from") \
    .show(truncate=False)

# %% Cell 5: atomic Delta MERGE (close old version + insert new version)


def apply_change_batch(batch):
    dim = DeltaTable.forPath(spark, DIM_PATH)
    current = dim.toDF().filter("is_current")

    # Change detection: products whose price differs from their current version
    changed = (
        batch.alias("s")
        .join(current.alias("t"), F.col("s.product_id") == F.col("t.product_id"))
        .filter(~F.col("t.scd_value").eqNullSafe(F.col("s.scd_value")))
        .select("s.*")
    )

    # Every batch row once with merge_key = product_id (closes the old version),
    # plus each changed row again with merge_key = NULL (can't match, so it is
    # inserted as the new current version). One MERGE does both in a single commit.
    staged = (
        batch.withColumn("merge_key", F.col("product_id"))
        .unionByName(changed.withColumn("merge_key", F.lit(None).cast("string")))
    )

    (
        dim.alias("t")
        .merge(staged.alias("s"), "t.product_id = s.merge_key AND t.is_current = true")
        .whenMatchedUpdate(
            condition="NOT (t.scd_value <=> s.scd_value)",
            set={"is_current": "false", "valid_to": "s.effective_from"},
        )
        .whenNotMatchedInsert(
            values={
                "product_id": "s.product_id",
                "category": "s.category",
                "product_brand": "s.product_brand",
                "scd_value": "s.scd_value",
                "valid_from": "s.effective_from",
                "valid_to": "CAST(NULL AS TIMESTAMP)",
                "is_current": "true",
                "change_source": "s.change_batch_id",
            }
        )
        .execute()
    )


apply_change_batch(change_batch)

# %% Cell 6: AFTER snapshot and checks
after = spark.read.format("delta").load(DIM_PATH)
after.filter(F.col("product_id").isin(sample_ids)) \
    .orderBy("product_id", "valid_from") \
    .show(truncate=False)

expected_changes = change_batch.filter("pct_change != 0").count()
total_rows = after.count()
current_rows = after.filter("is_current").count()
closed_rows = after.filter("NOT is_current").count()
print("Total rows:", total_rows, "| current:", current_rows,
      "| closed:", closed_rows, "| expected changes:", expected_changes)

assert current_rows == base.count(), "each product must have exactly one current version"
assert closed_rows == expected_changes, "closed versions must equal changed prices"
assert after.groupBy("product_id").agg(F.sum(F.col("is_current").cast("int")).alias("c")) \
    .filter("c != 1").count() == 0, "a product has zero or several current versions"
assert after.filter("NOT is_current AND valid_to IS NULL").count() == 0
assert after.filter("is_current AND valid_to IS NOT NULL").count() == 0

# %% Cell 7: rerun the same batch to show it is idempotent (no new changes)
apply_change_batch(change_batch)
print("Rows after rerun:", spark.read.format("delta").load(DIM_PATH).count())

(
    DeltaTable.forPath(spark, DIM_PATH).history()
    .select("version", "timestamp", "operation", "operationMetrics")
    .orderBy("version")
    .show(truncate=False)
)
