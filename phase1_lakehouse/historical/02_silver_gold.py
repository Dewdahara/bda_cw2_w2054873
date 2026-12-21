# Phase 1.1 Silver and Gold
# Runs in an Azure Synapse notebook attached to "sparksmall" (Spark 3.5).
# Each "# %%" block is one notebook cell.
#
# Silver: cast native types, build the Table 3 contract columns, give every row a
# stable record_id, reject rows with an invalid or empty product_id, and write a
# Delta table partitioned by category. The native Kaggle columns stay in the table
# under their original names, now typed.
#
# Generated (non-Kaggle) values: event_timestamp and summary_context. They follow
# fixed rules with no randomness, so every rerun gives the same values. The
# columns generated_fields and generation_rule label them in every row.

# %% Cell 1: configuration
from datetime import datetime, timezone

from delta.tables import DeltaTable
from pyspark.sql import functions as F

spark.conf.set("spark.sql.session.timeZone", "UTC")

STORAGE_ACCOUNT = "stbdacw2dahara"


def lake(container, path):
    return f"abfss://{container}@{STORAGE_ACCOUNT}.dfs.core.windows.net/{path}"


BRONZE_PATH = lake("bronze", "delta/consumer_electronics_raw")
SILVER_PATH = lake("silver", "delta/consumer_electronics_clean")
REJECTS_PATH = lake("silver", "delta/consumer_electronics_rejects")
GOLD_PRODUCT_PATH = lake("gold", "delta/product_metrics")
GOLD_CATEGORY_PATH = lake("gold", "delta/category_metrics")

# Deterministic event-time rule (documented seed): one record every 5 minutes
# from 2026-01-01 00:00 UTC, in source row order. 9,000 rows span about 31 days.
EVENT_TIME_ANCHOR = datetime(2026, 1, 1, tzinfo=timezone.utc)
EVENT_TIME_STEP_SECONDS = 300
GENERATION_RULE = (
    "event_timestamp = 2026-01-01T00:00:00Z + (source_row_number - 1) * 300s; "
    "summary_context = template v1 from ProductBrand, ProductCategory, "
    "ProductPrice, CustomerSatisfaction"
)

# %% Cell 2: read Bronze and split valid rows from rejects
bronze = spark.read.format("delta").load(BRONZE_PATH)
bronze_count = bronze.count()

pid = F.trim(F.col("ProductID"))
checked = bronze.withColumn(
    "reject_reason",
    F.when(F.col("ProductID").isNull() | (pid == ""), F.lit("empty product_id"))
    .when(~pid.rlike(r"^[0-9]+$"), F.lit("non-numeric product_id")),
)
rejects = checked.filter(F.col("reject_reason").isNotNull())
valid = checked.filter(F.col("reject_reason").isNull()).drop("reject_reason")

print("Bronze rows:  ", bronze_count)
print("Rejected rows:", rejects.count())
print("Valid rows:   ", valid.count())

# %% Cell 3: cast native types and build the Silver contract columns


def try_cast(column, sql_type):
    # Returns NULL instead of failing when a value can't be cast; Cell 4 counts them.
    return F.expr(f"try_cast(trim(`{column}`) AS {sql_type})")


typed = (
    valid
    .withColumn("product_id", pid)  # string key, taken before ProductID is cast
    .withColumn("ProductID", try_cast("ProductID", "INT"))
    .withColumn("ProductCategory", F.trim("ProductCategory"))
    .withColumn("ProductBrand", F.trim("ProductBrand"))
    .withColumn("ProductPrice", try_cast("ProductPrice", "DOUBLE"))
    .withColumn("CustomerAge", try_cast("CustomerAge", "INT"))
    .withColumn("CustomerGender", try_cast("CustomerGender", "INT"))
    .withColumn("PurchaseFrequency", try_cast("PurchaseFrequency", "INT"))
    .withColumn("CustomerSatisfaction", try_cast("CustomerSatisfaction", "INT"))
    .withColumn("PurchaseIntent", try_cast("PurchaseIntent", "INT"))
)

source_file_name = F.element_at(F.split("source_file", "/"), -1)
anchor_epoch = int(EVENT_TIME_ANCHOR.timestamp())

silver = typed.select(
    # Table 3 contract columns
    F.concat_ws(
        ":", source_file_name,
        F.lpad(F.col("source_row_number").cast("string"), 6, "0"),
    ).alias("record_id"),
    "product_id",
    F.col("ProductCategory").alias("category"),
    F.col("ProductPrice").cast("double").alias("primary_metric"),
    F.col("CustomerSatisfaction").cast("double").alias("secondary_metric"),
    F.col("PurchaseIntent").cast("int").alias("target_label"),
    F.timestamp_seconds(
        F.lit(anchor_epoch)
        + (F.col("source_row_number") - 1) * EVENT_TIME_STEP_SECONDS
    ).alias("event_timestamp"),
    F.format_string(
        "Brand %s, category %s, priced at %.2f (currency as published), "
        "customer satisfaction %d of 5.",
        "ProductBrand", "ProductCategory", "ProductPrice", "CustomerSatisfaction",
    ).alias("summary_context"),
    F.col("ProductPrice").cast("double").alias("scd_value"),
    # Provenance labels for generated values
    F.lit("event_timestamp,summary_context").alias("generated_fields"),
    F.lit(GENERATION_RULE).alias("generation_rule"),
    # Native Kaggle attributes, typed, original names
    "ProductID", "ProductCategory", "ProductBrand", "ProductPrice",
    "CustomerAge", "CustomerGender", "PurchaseFrequency",
    "CustomerSatisfaction", "PurchaseIntent",
    # Bronze metadata columns
    "source_row_number", "source_file", "source_provenance",
    "ingest_batch_id", "ingest_timestamp",
)

# %% Cell 4: data-quality checks before writing
total = silver.count()
distinct_ids = silver.select("record_id").distinct().count()
assert distinct_ids == total, f"record_id not unique: {distinct_ids} of {total}"

duplicate_products = (
    silver.groupBy("product_id").count().filter("count > 1").count()
)
print("Rows:", total, "| unique record_id:", distinct_ids,
      "| product_ids appearing more than once:", duplicate_products)

# NULLs here mean a value failed to cast
silver.select(
    [F.sum(F.col(c).isNull().cast("int")).alias(c) for c in [
        "primary_metric", "secondary_metric", "target_label",
        "CustomerAge", "CustomerGender", "PurchaseFrequency",
    ]]
).show()

# Range checks against the published value sets (all should be 0)
silver.select(
    F.sum((~F.col("CustomerSatisfaction").between(1, 5)).cast("int")).alias("satisfaction_outside_1_5"),
    F.sum((~F.col("PurchaseIntent").isin(0, 1)).cast("int")).alias("intent_not_0_1"),
    F.sum((~F.col("CustomerGender").isin(0, 1)).cast("int")).alias("gender_not_0_1"),
    F.sum((F.col("ProductPrice") <= 0).cast("int")).alias("price_not_positive"),
).show()

silver.select(
    "record_id", "product_id", "category", "primary_metric", "secondary_metric",
    "target_label", "event_timestamp", "summary_context",
).show(5, truncate=False)

# %% Cell 5: write Silver (partitioned by category) and the rejects table
(
    silver.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .partitionBy("category")
    .save(SILVER_PATH)
)
(
    rejects.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(REJECTS_PATH)
)

# %% Cell 6: verify Silver
silver_check = spark.read.format("delta").load(SILVER_PATH)
print("Silver rows:", silver_check.count())
silver_check.groupBy("category").count().orderBy("category").show()

print("Partition folders:")
for item in mssparkutils.fs.ls(SILVER_PATH):
    print(" ", item.name)

(
    DeltaTable.forPath(spark, SILVER_PATH).history()
    .select("version", "timestamp", "operation", "operationParameters", "operationMetrics")
    .show(truncate=False)
)

# %% Cell 7: Gold aggregates
# Units (Track ODD):
#   avg_primary_metric   = mean ProductPrice, in the dataset's unstated currency unit
#   avg_secondary_metric = mean CustomerSatisfaction on the 1-5 scale
#   target_rate          = share of records with PurchaseIntent = 1 (0 to 1)
# Business reading: which categories and products combine high price, low
# satisfaction and low purchase intention.
s = spark.read.format("delta").load(SILVER_PATH)


def metrics():
    return [
        F.count("*").alias("record_count"),
        F.round(F.avg("primary_metric"), 2).alias("avg_primary_metric"),
        F.round(F.avg("secondary_metric"), 4).alias("avg_secondary_metric"),
        F.round(F.avg("target_label"), 4).alias("target_rate"),
    ]


gold_product = s.groupBy("category", "product_id").agg(*metrics())
gold_category = s.groupBy("category").agg(
    F.countDistinct("product_id").alias("distinct_products"), *metrics()
)

(
    gold_product.write.format("delta")
    .mode("overwrite").option("overwriteSchema", "true")
    .save(GOLD_PRODUCT_PATH)
)
(
    gold_category.write.format("delta")
    .mode("overwrite").option("overwriteSchema", "true")
    .save(GOLD_CATEGORY_PATH)
)

# %% Cell 8: verify Gold
gp = spark.read.format("delta").load(GOLD_PRODUCT_PATH)
print("Gold product rows:", gp.count())
gp.groupBy("record_count").count().show()  # how many products have 1, 2, ... records
gp.orderBy("category", "product_id").show(5, truncate=False)

spark.read.format("delta").load(GOLD_CATEGORY_PATH).orderBy("category").show(truncate=False)
