# Databricks notebook source
# MAGIC %md
# MAGIC # 05 Gold Validation
# MAGIC Validate persisted Silver and Gold tables. Apply logs all results before raising on failures. Pass the same job run_id to tasks 03, 04 and 05.

# COMMAND ----------

import uuid
from datetime import datetime, timezone
from pyspark.sql import functions as F
from pyspark.sql.window import Window

dbutils.widgets.dropdown("mode", "preview", ["preview", "apply"])
dbutils.widgets.text("run_id", "")
mode = dbutils.widgets.get("mode")
if mode not in ("preview", "apply"):
    raise ValueError("Use preview or apply")
gold_batch_id = dbutils.widgets.get("run_id").strip() or str(uuid.uuid4())
now = datetime.now(timezone.utc)
catalog_name, silver_schema, gold_schema = "adventureworks", "silver", "gold"

def read_silver(name):
    return spark.table(f"{catalog_name}.{silver_schema}.{name}")

def read_gold(name):
    return spark.table(f"{catalog_name}.{gold_schema}.{name}")

print(mode, gold_batch_id)

# COMMAND ----------

gold_mapping = {
    "dim_date": "calendar",
    "dim_territory": "territories",
    "dim_product": "products",
    "dim_customer": "customers",
    "fact_sales": "sales",
    "fact_returns": "returns"
}

relationships = [
    ("fact_sales", "dim_customer", "CustomerSK", "CustomerSK"),
    ("fact_sales", "dim_product", "ProductKey", "ProductKey"),
    ("fact_sales", "dim_territory", "TerritoryKey", "TerritoryKey"),
    ("fact_sales", "dim_date", "OrderDateKey", "DateKey"),

    ("fact_returns", "dim_product", "ProductKey", "ProductKey"),
    ("fact_returns", "dim_territory", "TerritoryKey", "TerritoryKey"),
    ("fact_returns", "dim_date", "ReturnDateKey", "DateKey")
]

# COMMAND ----------

def invalid_history(df):
    order = Window.partitionBy("CustomerKey").orderBy("EffectiveFrom","CustomerSK")
    versions = df.withColumn("_next", F.lead("EffectiveFrom").over(order))
    return versions.filter(
        F.col("CustomerKey").isNull() | F.col("CustomerSK").isNull() |
        F.col("RowHash").isNull() | F.col("EffectiveFrom").isNull() |
        F.col("IsCurrent").isNull() |
        (F.col("IsCurrent") != F.col("_next").isNull()) |
        ~F.col("EffectiveTo").eqNullSafe(F.col("_next")) |
        (F.col("EffectiveTo") <= F.col("EffectiveFrom"))
    )

# COMMAND ----------

checks = []
def check(kind,table,rule,expected,actual):
    passed = expected is not None and actual is not None and expected==actual
    checks.append((gold_batch_id,gold_batch_id,kind,table,rule,expected,actual,"PASS" if passed else "FAIL"))

for gold,silver in gold_mapping.items():
    df = read_gold(gold)
    if gold=="dim_customer":
        df = df.filter("IsCurrent")
    check("ROW_COUNT",gold,"Silver vs Gold",read_silver(silver).count(),df.count())

for child,parent,fk,pk in relationships:
    lookup = read_gold(parent).select(F.col(pk).alias(fk))
    missing = read_gold(child).join(lookup,fk,"left_anti").count()
    check("FOREIGN_KEY",child,f"{fk} -> {parent}",0,missing)

for name,key in [("dim_customer","CustomerSK"),("dim_product","ProductKey"),
                 ("dim_territory","TerritoryKey"),("dim_date","DateKey"),("fact_sales","SalesOrderLineKey")]:
    n,unique = read_gold(name).select(F.count("*"),F.countDistinct(key)).first()
    check("KEY",name,key,n,unique)

check("HISTORY","dim_customer","Invalid version intervals",0,invalid_history(read_gold("dim_customer")).count())

for table,src,q,a,c,p in [
    ("fact_sales","sales","OrderQuantity","SalesAmount","TotalCost","GrossProfit"),
    ("fact_returns","returns","ReturnQuantity","EstimatedReturnAmount","EstimatedReturnCost","EstimatedReturnProfit")
]:
    bad = f"""UnitPrice IS NULL OR UnitCost IS NULL OR {q} IS NULL OR {q} <= 0
        OR {a} IS NULL OR {c} IS NULL OR {p} IS NULL
        OR {a} <> UnitPrice * {q} OR {c} <> UnitCost * {q} OR {p} <> {a} - {c}"""
    units,errors = read_gold(table).select(F.sum(q),F.count(F.when(F.expr(bad),1))).first()
    check("QUANTITY",table,q,read_silver(src).select(F.sum(q)).first()[0],units)
    check("FINANCIAL",table,"Invalid money or quantity",0,errors)


# COMMAND ----------

schema = """validation_run_id STRING, gold_batch_id STRING, check_type STRING,
table_name STRING, check_name STRING, expected_value BIGINT, actual_value BIGINT, status STRING"""
report = spark.createDataFrame(checks,schema).withColumn("validation_timestamp",F.lit(now).cast("timestamp"))
display(report.orderBy("status","table_name","check_type"))

def finish():
    if len(checks)!=23:
        raise ValueError("Incomplete Gold checks")
    if mode=="apply":
        target = "adventureworks.audit.gold_validation_log"
        spark.sql("CREATE SCHEMA IF NOT EXISTS adventureworks.audit")
        spark.sql(f"CREATE TABLE IF NOT EXISTS {target} ({schema}, validation_timestamp TIMESTAMP) USING DELTA")
        report.createOrReplaceTempView("gold_validation_batch")
        spark.sql(f"""MERGE INTO {target} t USING gold_validation_batch s
            ON t.validation_run_id=s.validation_run_id AND t.check_type=s.check_type
            AND t.table_name=s.table_name AND t.check_name=s.check_name
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *""")
    failures = [row[3:5] for row in checks if row[-1]=="FAIL"]
    if failures:
        raise ValueError(f"Gold validation failed: {failures}")
    print(len(checks),"checks passed",mode)

finish()
