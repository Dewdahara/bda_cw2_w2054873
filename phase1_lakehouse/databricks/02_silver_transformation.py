# Databricks notebook source

from pyspark.sql import functions as F, Window
from delta.tables import DeltaTable
spark.conf.set("spark.sql.session.timeZone", "UTC")
ACCOUNT = "stbdacw2dahara"
def path(zone, suffix):
    return f"abfss://{zone}@{ACCOUNT}.dfs.core.windows.net/{suffix}"
RAW = path("bronze","source/consumer_electronics_sales_data.csv")
B = path("bronze","databricks/delta/electronics")
S = path("silver","databricks/delta/electronics")
G = path("gold","databricks/delta/")
SEED = 6006
NATIVE = ["ProductID","ProductCategory","ProductBrand","ProductPrice","CustomerAge","CustomerGender","PurchaseFrequency","CustomerSatisfaction","PurchaseIntent"]
def read_delta(p):
    return spark.read.format("delta").load(p)
def write_delta(df,p):
    df.write.format("delta").mode("errorifexists").save(p)


# COMMAND ----------

bronze=read_delta(B)
types=["int","string","string","double","int","int","int","int","int"]
typed=bronze
for col,typ in zip(NATIVE,types):
    typed=typed.withColumn(col,F.col(col).cast(typ))
invalid=typed.filter(F.col("ProductID").isNull() | (F.col("ProductID")<=0))
valid=typed.filter(F.col("ProductID").isNotNull() & (F.col("ProductID")>0))
print("Input",bronze.count(),"Rejected",invalid.count())
assert valid.count()==9000 and invalid.count()==0
assert valid.select("ProductID").distinct().count()==valid.count()
assert valid.filter("CustomerSatisfaction NOT BETWEEN 1 AND 5 OR PurchaseIntent NOT IN (0,1)").count()==0
assert valid.select(*NATIVE).dropna().count()==9000
silver=(valid.withColumn("record_id",F.sha2(F.concat_ws("|",F.col("source_sha256"),F.col("ProductID").cast("string")),256))
.withColumn("product_id",F.col("ProductID").cast("string"))
.withColumn("category",F.col("ProductCategory"))
.withColumn("primary_metric",F.col("ProductPrice"))
.withColumn("secondary_metric",F.col("CustomerSatisfaction").cast("double"))
.withColumn("target_label",F.col("PurchaseIntent"))
.withColumn("event_timestamp",F.to_timestamp(F.from_unixtime(F.lit(1767225600)+ (F.col("ProductID")-5874)*300+SEED)))
.withColumn("summary_context",F.format_string("Brand %s; category %s; listed price %.2f (source units); satisfaction %d/5.",F.col("ProductBrand"),F.col("ProductCategory"),F.col("ProductPrice"),F.col("CustomerSatisfaction")))
.withColumn("scd_value",F.col("ProductPrice"))
.withColumn("event_timestamp_origin",F.lit("synthetic"))
.withColumn("summary_context_origin",F.lit("generated from native attributes"))
.withColumn("generation_seed",F.lit(SEED)))
assert silver.select("record_id").distinct().count()==9000
silver.printSchema()
display(silver.limit(5))


# COMMAND ----------

silver.write.format("delta").partitionBy("category").mode("errorifexists").save(S)
saved=read_delta(S)
assert saved.count()==9000
assert saved.select("category").distinct().count()==5
print(S,saved.count())
display(saved.groupBy("category").count().orderBy("category"))
display(DeltaTable.forPath(spark,S).detail())
saved.filter(F.col("category")=="Laptops").explain(True)

