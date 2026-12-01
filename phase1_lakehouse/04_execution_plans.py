# Phase 1.3 Execution plan and Spark optimisation critique
# Runs in an Azure Synapse notebook attached to "sparksmall" (Spark 3.5).
# Each "# %%" block is one notebook cell.
#
# Question: count low-satisfaction records (CustomerSatisfaction <= 2) by
# ProductCategory and ProductBrand. Both versions read the same original CSV, so
# the runtime comparison is fair.

# %% Cell 1: configuration
import statistics
import time
from operator import add

from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, IntegerType, StringType,
                               StructField, StructType)

STORAGE_ACCOUNT = "stbdacw2dahara"


def lake(container, path):
    return f"abfss://{container}@{STORAGE_ACCOUNT}.dfs.core.windows.net/{path}"


SOURCE_PATH = lake("bronze", "source/consumer_electronics_sales_data.csv")
SILVER_PATH = lake("silver", "delta/consumer_electronics_clean")
RUNS = 5
sc = spark.sparkContext

SCHEMA = StructType([
    StructField("ProductID", IntegerType()),
    StructField("ProductCategory", StringType()),
    StructField("ProductBrand", StringType()),
    StructField("ProductPrice", DoubleType()),
    StructField("CustomerAge", IntegerType()),
    StructField("CustomerGender", IntegerType()),
    StructField("PurchaseFrequency", IntegerType()),
    StructField("CustomerSatisfaction", IntegerType()),
    StructField("PurchaseIntent", IntegerType()),
])

for key in ["spark.sql.adaptive.enabled", "spark.sql.shuffle.partitions",
            "spark.sql.codegen.wholeStage"]:
    print(key, "=", spark.conf.get(key))

# %% Cell 2: RDD version (map, filter, reduceByKey)
# The CSV has no quoted fields and every line has 9 values, so split(",") is safe.


def parse(line):
    f = line.split(",")
    return f[1], f[2], int(f[7])  # category, brand, satisfaction


lines = sc.textFile(SOURCE_PATH)
header = lines.first()
low_rdd = (
    lines.filter(lambda line: line != header)
    .map(parse)
    .filter(lambda r: r[2] <= 2)
    .map(lambda r: ((r[0], r[1]), 1))
    .reduceByKey(add)
)

sc.setJobDescription("1.3 RDD map + reduceByKey")
rdd_result = dict(low_rdd.collect())
print("RDD groups:", len(rdd_result), "| records counted:", sum(rdd_result.values()))
print("Input partitions:", lines.getNumPartitions(),
      "| after reduceByKey:", low_rdd.getNumPartitions())
print(low_rdd.toDebugString().decode())

# %% Cell 3: DataFrame version (Catalyst) and its plans
df = spark.read.option("header", True).schema(SCHEMA).csv(SOURCE_PATH)
low_df = (
    df.filter(F.col("CustomerSatisfaction") <= 2)
    .groupBy("ProductCategory", "ProductBrand")
    .count()
)

# Parsed, analysed, optimised and physical plans. With AQE on, the physical plan
# here is the initial one (isFinalPlan=false); the final plan is in the Spark UI
# SQL tab after the query runs.
low_df.explain(extended=True)

sc.setJobDescription("1.3 DataFrame filter + groupBy")
df_result = {(r.ProductCategory, r.ProductBrand): r["count"] for r in low_df.collect()}
low_df.orderBy("ProductCategory", "ProductBrand").show(25)

# %% Cell 4: both versions must give identical counts
assert rdd_result == df_result, "RDD and DataFrame results differ"
print("Identical results:", len(df_result), "groups,", sum(df_result.values()), "records")

# %% Cell 5: runtime comparison - pipelines rebuilt each run so no shuffle is reused
# (Reusing low_rdd / low_df would let Spark skip the already-written shuffle stage,
# so only the final step would be timed.)


def rdd_job():
    src = sc.textFile(SOURCE_PATH)
    head = src.first()
    return (src.filter(lambda line: line != head).map(parse)
            .filter(lambda r: r[2] <= 2)
            .map(lambda r: ((r[0], r[1]), 1))
            .reduceByKey(add).collect())


def df_job():
    return (spark.read.option("header", True).schema(SCHEMA).csv(SOURCE_PATH)
            .filter(F.col("CustomerSatisfaction") <= 2)
            .groupBy("ProductCategory", "ProductBrand").count().collect())


def time_runs(action):
    times = []
    for _ in range(RUNS):
        start = time.perf_counter()
        action()
        times.append(time.perf_counter() - start)
    return times


sc.setJobDescription("1.3 timing RDD (full)")
rdd_times = time_runs(rdd_job)
sc.setJobDescription("1.3 timing DataFrame (full)")
df_times = time_runs(df_job)
sc.setJobDescription(None)

for name, t in [("RDD", rdd_times), ("DataFrame", df_times)]:
    print(f"{name:10s} median {statistics.median(t):.3f}s  "
          f"runs: {', '.join(f'{x:.3f}' for x in t)}")

# %% Cell 6: Lakehouse extra - partition pruning on the Silver Delta table
# Filtering on the partition column (category) lets Spark skip the other four
# category folders. Look for PartitionFilters and PushedFilters in the output.
silver = spark.read.format("delta").load(SILVER_PATH)
(
    silver.filter((F.col("category") == "Laptops") & (F.col("secondary_metric") <= 2))
    .groupBy("category", "ProductBrand")
    .count()
    .explain(mode="formatted")
)
