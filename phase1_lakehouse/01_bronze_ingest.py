# Phase 1.1 Bronze ingestion
# Runs in an Azure Synapse notebook attached to the Spark pool "sparksmall" (Spark 3.5).
# Each "# %%" block is one notebook cell.
#
# Bronze rule: keep the downloaded Kaggle CSV exactly as published.
#  - The original file stays untouched at bronze/source/.
#  - Every value is read as text (no type inference), so nothing is converted or lost.
#  - Only metadata columns are added (named as in the brief): ingest_timestamp,
#    source_file, source_provenance, plus source_row_number and ingest_batch_id.
#    They are not Kaggle fields.

# %% Cell 1: environment and quota test (also proves RDDs work on this pool)
print("Spark version:", spark.version)
sc = spark.sparkContext
rdd = sc.parallelize(range(10)).map(lambda x: x * 2)
print("Result:", rdd.collect())
print(rdd.toDebugString().decode())

# %% Cell 2: configuration
from datetime import datetime, timezone

from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StructField, StructType

STORAGE_ACCOUNT = "stbdacw2dahara"
SOURCE_PATH = (
    f"abfss://bronze@{STORAGE_ACCOUNT}.dfs.core.windows.net/"
    "source/consumer_electronics_sales_data.csv"
)
BRONZE_PATH = (
    f"abfss://bronze@{STORAGE_ACCOUNT}.dfs.core.windows.net/"
    "delta/consumer_electronics_raw"
)
EXPECTED_COLUMNS = [
    "ProductID", "ProductCategory", "ProductBrand", "ProductPrice",
    "CustomerAge", "CustomerGender", "PurchaseFrequency",
    "CustomerSatisfaction", "PurchaseIntent",
]
BATCH_ID = datetime.now(timezone.utc).strftime("bronze_%Y%m%dT%H%M%SZ")

# Set this to the day you downloaded the CSV from Kaggle (same date as in README.md).
DATE_ACCESSED = "2026-11-30"
assert DATE_ACCESSED != "YYYY-MM-DD", "Set DATE_ACCESSED before running"
SOURCE_PROVENANCE = (
    "Kaggle dataset rabieelkharoua/consumer-electronics-sales-dataset "
    "(https://www.kaggle.com/datasets/rabieelkharoua/consumer-electronics-sales-dataset); "
    f"file consumer_electronics_sales_data.csv; accessed {DATE_ACCESSED}; "
    "unmodified original"
)
print("Batch:", BATCH_ID)

# %% Cell 3: read the original CSV without changing any value
raw = (
    spark.read
    .option("header", True)
    .option("inferSchema", False)   # every column stays a string, as in the file
    .option("mode", "FAILFAST")     # stop on a malformed row instead of dropping it
    .csv(SOURCE_PATH)
)
assert raw.columns == EXPECTED_COLUMNS, f"Unexpected header: {raw.columns}"
print("Rows read:", raw.count())
print("Input partitions:", raw.rdd.getNumPartitions())
raw.printSchema()

# %% Cell 4: add the source row number and audit metadata
# zipWithIndex numbers rows in file order (partition by partition), so the number
# is the row's position in the original CSV, starting at 1 after the header.
schema_with_row = StructType(
    raw.schema.fields + [StructField("source_row_number", LongType(), False)]
)
numbered = spark.createDataFrame(
    raw.rdd.zipWithIndex().map(lambda pair: tuple(pair[0]) + (pair[1] + 1,)),
    schema_with_row,
)
bronze = (
    numbered
    .withColumn("ingest_timestamp", F.current_timestamp())  # UTC
    .withColumn("source_file", F.lit(SOURCE_PATH))
    .withColumn("source_provenance", F.lit(SOURCE_PROVENANCE))
    .withColumn("ingest_batch_id", F.lit(BATCH_ID))
)

# %% Cell 5: write the Bronze Delta table
# Overwrite makes a rerun safe (no duplicate rows). Delta keeps the earlier
# versions in its transaction log, visible in Cell 6. overwriteSchema lets this
# run replace the first version's "_"-prefixed metadata column names.
(
    bronze.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(BRONZE_PATH)
)

# %% Cell 6: verify the table and show the Delta transaction log
check = spark.read.format("delta").load(BRONZE_PATH)
print("Bronze rows:", check.count())
check.printSchema()
check.orderBy("source_row_number").show(5, truncate=False)

print("Files in the table folder:")
for item in mssparkutils.fs.ls(BRONZE_PATH):
    print(" ", item.name)

(
    DeltaTable.forPath(spark, BRONZE_PATH).history()
    .select("version", "timestamp", "operation", "operationMetrics")
    .show(truncate=False)
)
