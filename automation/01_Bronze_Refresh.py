# Databricks notebook source
# MAGIC %md
# MAGIC # AdventureWorks Bronze refresh
# MAGIC One complete CSV snapshot per table. Keep the source files stable during the run.
# MAGIC Run in preview first. Apply replaces changed snapshots, including source deletions.
# MAGIC Use one writer at a time. Each table commits separately. A retry compares all files again.
# MAGIC Requires the existing adventureworks catalog and bronze schema.

# COMMAND ----------

from pyspark.sql import functions as F
from functools import reduce
import uuid

dbutils.widgets.dropdown("mode", "preview", ["preview", "apply"])
dbutils.widgets.text("run_id", "")
mode = dbutils.widgets.get("mode")
if mode not in ("preview", "apply"):
    raise ValueError("Expected preview or apply")
run_id = dbutils.widgets.get("run_id").strip() or str(uuid.uuid4())
root = "abfss://transform@<your-storage-account>.dfs.core.windows.net/"
file_mapping = {
    "AdventureWorks_Calendar.csv": "calendar",
    "AdventureWorks_Customers.csv": "customers",
    "AdventureWorks_Product_Categories.csv": "product_categories",
    "AdventureWorks_Product_Subcategories.csv": "product_subcategories",
    "AdventureWorks_Products.csv": "products",
    "AdventureWorks_Returns.csv": "returns",
    "AdventureWorks_Sales_2015.csv": "sales_2015",
    "AdventureWorks_Sales_2016.csv": "sales_2016",
    "AdventureWorks_Sales_2017.csv": "sales_2017",
    "AdventureWorks_Territories.csv": "territories"
}
encodings = {"AdventureWorks_Customers.csv": "windows-1252"}
metadata = ["_ingestion_date", "_source_file", "_batch_id"]

# COMMAND ----------

def read_snapshot(filename):
    return (spark.read.option("header", True).option("inferSchema", False)
            .option("encoding", encodings.get(filename, "UTF-8"))
            .option("mode", "FAILFAST").csv(root + filename))

def compare_snapshot(filename, target):
    source = read_snapshot(filename)
    cols = source.columns
    damaged = reduce(lambda a,b: a | b, [F.col(c).contains("\ufffd") for c in cols])
    stats = source.agg(F.count("*").alias("n"),
                       F.count(F.when(damaged, 1)).alias("bad")).first()
    if not stats.n or stats.bad:
        raise ValueError(f"{filename}: {stats.n} rows, {stats.bad} with replacement characters")
    if not spark.catalog.tableExists(target):
        return source, stats.n, stats.n, 0, "CREATE"
    old = spark.table(target)
    if set(old.columns) != set(cols + metadata):
        raise ValueError(f"Column mismatch for {target}. Review schema before writing.")
    # EXCEPT ALL preserves duplicates. A modified row appears once on each side.
    previous = old.select(*cols)
    diff = (source.exceptAll(previous).select(F.lit(1).alias("side"))
            .unionByName(previous.exceptAll(source).select(F.lit(-1).alias("side"))))
    counts = {r.side:r["count"] for r in diff.groupBy("side").count().collect()}
    added, removed = counts.get(1,0), counts.get(-1,0)
    return source, stats.n, added, removed, "REFRESH" if added or removed else "UNCHANGED"

# COMMAND ----------

plan = {}
for filename, table in file_mapping.items():
    target = f"adventureworks.bronze.{table}"
    plan[target] = (filename, *compare_snapshot(filename, target))
    print(target, plan[target][-1])
display(spark.createDataFrame(
    [(t,n,a,d,op) for t,(_,_,n,a,d,op) in plan.items()],
    ["target","source_rows","added","removed","action"]))
print(mode, run_id)

# COMMAND ----------

def apply_plan():
    # Separate log keeps the existing initial-load audit contract intact.
    log = "adventureworks.audit.bronze_refresh_log"
    spark.sql("CREATE SCHEMA IF NOT EXISTS adventureworks.audit")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {log} (
        run_id STRING, target_table STRING, source_file STRING, source_count BIGINT,
        target_count BIGINT, operation_name STRING, status STRING, checked_at TIMESTAMP
    ) USING DELTA""")
    for target,(filename,source,n,added,removed,op) in plan.items():
        actual, status = -1, "FAIL"
        try:
            if op != "UNCHANGED":
                # Preserve the original Bronze column order and tracking fields.
                out = (source.withColumn("_ingestion_date", F.current_timestamp())
                       .withColumn("_source_file", F.lit(filename))
                       .withColumn("_batch_id", F.lit(run_id)))
                out.write.format("delta").mode("error" if op=="CREATE" else "overwrite").saveAsTable(target)
            actual = spark.table(target).count()
            if actual != n:
                raise ValueError(f"{target} expected {n}, got {actual}")
            status = "PASS"
        finally:
            (spark.createDataFrame([(run_id,target,filename,n,actual,op,status)],
                ["run_id","target_table","source_file","source_count","target_count","operation_name","status"])
             .withColumn("checked_at",F.current_timestamp())
             .write.format("delta").mode("append").saveAsTable(log))

if mode == "apply":
    apply_plan()
else:
    print("Preview only. No tables or logs written.")
