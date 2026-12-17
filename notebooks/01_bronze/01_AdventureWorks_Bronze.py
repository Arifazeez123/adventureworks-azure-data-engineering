# Databricks notebook source
from pyspark.sql.functions import *
import uuid

# COMMAND ----------

spark.sql("USE CATALOG adventureworks")
spark.sql("USE SCHEMA bronze")

# COMMAND ----------

display(spark.sql("SHOW EXTERNAL LOCATIONS"))

# COMMAND ----------

storage_account = "<your-storage-account>"
container = "transform"

raw_path = f"abfss://{container}@{storage_account}.dfs.core.windows.net/"

print(raw_path)

# COMMAND ----------

display(dbutils.fs.ls(raw_path))

# COMMAND ----------

df_customers = (
    spark.read
    .format("csv")
    .option("header", "true")
    .option("inferSchema", "false")
    .load(raw_path + "AdventureWorks_Customers.csv")
)

display(df_customers.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC inspect data
# MAGIC

# COMMAND ----------

print("Total rows:", df_customers.count())
print("Total columns:", len(df_customers.columns))

# COMMAND ----------

batch_id = str(uuid.uuid4())

df_customers_bronze = (
    df_customers
    .withColumn("_ingestion_date", current_timestamp())
    .withColumn("_source_file", col("_metadata.file_name"))
    .withColumn("_batch_id", lit(batch_id))
)

display(df_customers_bronze.limit(10))

# COMMAND ----------

(
    df_customers_bronze.write
    .format("delta")
    .mode("error")
    .saveAsTable("adventureworks.bronze.customers")
)

# COMMAND ----------

df_check = spark.table("adventureworks.bronze.customers")

display(df_check.limit(10))

# COMMAND ----------

source_count = df_customers.count()
target_count = df_check.count()

print("Source count:", source_count)
print("Target count:", target_count)

if source_count == target_count:
    print("Validation successful")
else:
    print("Row count mismatch")

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC Automate the Bronze ingestion for all 10 files using a Python dictionary, reusable function and for loop.

# COMMAND ----------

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

# COMMAND ----------

def ingest_bronze(file_name, table_name, batch_id):

    target_table = f"adventureworks.bronze.{table_name}"

    if spark.catalog.tableExists(target_table):
        print(f"Skipped: {target_table} already exists")
        return

    # Read CSV
    df = (
        spark.read
        .format("csv")
        .option("header", "true")
        .option("inferSchema", "false")
        .load(raw_path + file_name)
    )

    # Add metadata
    df_bronze = (
        df.withColumn("_ingestion_date", current_timestamp())
          .withColumn("_source_file", col("_metadata.file_name"))
          .withColumn("_batch_id", lit(batch_id))
    )

    # Write Delta table
    (
        df_bronze.write
        .format("delta")
        .mode("error")
        .saveAsTable(target_table)
    )

    print(f"Successfully loaded: {target_table}")

# COMMAND ----------

batch_id = str(uuid.uuid4())

for file_name, table_name in file_mapping.items():

    ingest_bronze(file_name, table_name, batch_id)

# COMMAND ----------

# MAGIC %md
# MAGIC data validation

# COMMAND ----------

validation_results = []

for file_name, table_name in file_mapping.items():

    source_df = (
        spark.read
        .option("header", "true")
        .csv(raw_path + file_name)
    )

    target_df = spark.table(
        f"adventureworks.bronze.{table_name}"
    )

    source_count = source_df.count()
    target_count = target_df.count()

    status = "PASS" if source_count == target_count else "FAIL"

    validation_results.append(
        (table_name, source_count, target_count, status)
    )

# COMMAND ----------

validation_df = spark.createDataFrame(
    validation_results,
    ["table_name", "source_count", "target_count", "status"]
)

display(validation_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Audit 
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS adventureworks.audit;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS adventureworks.audit.ingestion_log
# MAGIC (
# MAGIC     validation_run_id STRING,
# MAGIC     batch_id STRING,
# MAGIC     source_file STRING,
# MAGIC     target_table STRING,
# MAGIC     source_count BIGINT,
# MAGIC     target_count BIGINT,
# MAGIC     status STRING,
# MAGIC     validation_timestamp TIMESTAMP
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

import uuid
from pyspark.sql.functions import current_timestamp

validation_run_id = str(uuid.uuid4())

audit_records = []

for row in validation_df.collect():

    table_name = row["table_name"]
    target_table = f"adventureworks.bronze.{table_name}"

    metadata = (
        spark.table(target_table)
        .select("_batch_id", "_source_file")
        .distinct()
        .collect()
    )

    if len(metadata) != 1:
        raise ValueError(
            f"Expected one ingestion batch and file for {table_name}"
        )

    audit_records.append((
        validation_run_id,
        metadata[0]["_batch_id"],
        metadata[0]["_source_file"],
        target_table,
        row["source_count"],
        row["target_count"],
        row["status"]
    ))

# COMMAND ----------

audit_df = spark.createDataFrame(
    audit_records,
    [
        "validation_run_id",
        "batch_id",
        "source_file",
        "target_table",
        "source_count",
        "target_count",
        "status"
    ]
)

audit_df = audit_df.withColumn(
    "validation_timestamp",
    current_timestamp()
)

display(audit_df)

# COMMAND ----------

(
    audit_df.write
    .format("delta")
    .mode("append")
    .saveAsTable("adventureworks.audit.ingestion_log")
)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM adventureworks.audit.ingestion_log
# MAGIC ORDER BY validation_timestamp DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     validation_run_id,
# MAGIC     COUNT(*) AS total_tables,
# MAGIC     SUM(source_count) AS total_source_rows,
# MAGIC     SUM(target_count) AS total_target_rows,
# MAGIC     SUM(CASE WHEN status = 'PASS' THEN 1 ELSE 0 END)
# MAGIC         AS passed_tables,
# MAGIC     SUM(CASE WHEN status = 'FAIL' THEN 1 ELSE 0 END)
# MAGIC         AS failed_tables
# MAGIC FROM adventureworks.audit.ingestion_log
# MAGIC GROUP BY validation_run_id;

# COMMAND ----------

encoding_mapping = {
    "AdventureWorks_Customers.csv": "windows-1252"
}


# COMMAND ----------

encoding = encoding_mapping.get(file_name, "UTF-8")

df = (
    spark.read
    .format("csv")
    .option("header", "true")
    .option("inferSchema", "false")
    .option("encoding", encoding)
    .load(raw_path + file_name)
)