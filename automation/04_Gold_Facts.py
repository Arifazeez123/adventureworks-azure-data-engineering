# Databricks notebook source
# MAGIC %md
# MAGIC # 04 Gold Facts
# MAGIC Read persisted dimensions after task 03. Apply replaces both facts after checks. Values use current catalogue prices. Returns retain all occurrences.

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

def add_gold_metadata(df, batch_id):
    return (df.withColumn("_gold_processed_at", F.lit(now).cast("timestamp"))
              .withColumn("_gold_batch_id", F.lit(batch_id)))

# COMMAND ----------

dim_customer_df = read_gold("dim_customer")

dim_product_df = read_gold("dim_product")

dim_date_df = read_gold("dim_date")

dim_territory_df = read_gold("dim_territory")

sales_df = read_silver("sales")

product_lookup = dim_product_df.select(
    "ProductKey",
    F.col("ProductPrice").alias("UnitPrice"),
    F.col("ProductCost").alias("UnitCost")
)

date_lookup = dim_date_df.select(
    F.col("Date").alias("OrderDate"),
    F.col("DateKey").alias("OrderDateKey")
)

territory_lookup = dim_territory_df.select(
    "TerritoryKey"
)

returns_df = read_silver("returns")

return_date_lookup = dim_date_df.select(
    F.col("Date").alias("ReturnDate"),
    F.col("DateKey").alias("ReturnDateKey")
)

# COMMAND ----------

# Sales only have a date. Use the last observed version on that UTC day.
# For orders before the first observation, use the earliest known snapshot.
spark.conf.set("spark.sql.session.timeZone","UTC")
w = Window.partitionBy("CustomerKey").orderBy("EffectiveFrom","CustomerSK")
versions = dim_customer_df.withColumn("_version",F.row_number().over(w)).alias("v")
orders = sales_df.alias("o")
as_of = (
    (F.col("o.CustomerKey")==F.col("v.CustomerKey")) &
    ((F.col("v._version")==1) | (F.to_date("v.EffectiveFrom")<=F.col("o.OrderDate"))) &
    (F.col("v.EffectiveTo").isNull() | (F.to_date("v.EffectiveTo")>F.col("o.OrderDate")))
)
sales_joined = (orders.join(versions,as_of,"left").select("o.*","v.CustomerSK")
                .join(product_lookup,"ProductKey","left").join(date_lookup,"OrderDate","left"))

# COMMAND ----------

sales_calculated = (
    sales_joined

    .withColumn(
        "SalesAmount",
        (
            F.col("OrderQuantity") *
            F.col("UnitPrice")
        ).cast("decimal(24,4)")
    )

    .withColumn(
        "TotalCost",
        (
            F.col("OrderQuantity") *
            F.col("UnitCost")
        ).cast("decimal(24,4)")
    )

    .withColumn(
        "GrossProfit",
        (
            F.col("SalesAmount") -
            F.col("TotalCost")
        ).cast("decimal(25,4)")
    )
)

fact_sales = sales_calculated.select(

    # Transaction identifiers
    "SalesOrderLineKey",
    "OrderNumber",
    "OrderLineItem",

    # Dimension foreign keys
    "OrderDateKey",
    "CustomerSK",
    "ProductKey",
    "TerritoryKey",

    # Transaction attributes
    "StockDate",

    # Measures
    "OrderQuantity",
    "UnitPrice",
    "UnitCost",
    "SalesAmount",
    "TotalCost",
    "GrossProfit"
)

fact_sales = add_gold_metadata(
    fact_sales,
    gold_batch_id
)

# COMMAND ----------

returns_joined = (
    returns_df

    .join(
        product_lookup,
        on="ProductKey",
        how="left"
    )

    .join(
        return_date_lookup,
        on="ReturnDate",
        how="left"
    )
)

returns_calculated = (
    returns_joined

    .withColumn(
        "EstimatedReturnAmount",
        (
            F.col("ReturnQuantity") *
            F.col("UnitPrice")
        ).cast("decimal(24,4)")
    )

    .withColumn(
        "EstimatedReturnCost",
        (
            F.col("ReturnQuantity") *
            F.col("UnitCost")
        ).cast("decimal(24,4)")
    )

    .withColumn(
        "EstimatedReturnProfit",
        (
            F.col("EstimatedReturnAmount") -
            F.col("EstimatedReturnCost")
        ).cast("decimal(25,4)")
    )
)

fact_returns = returns_calculated.select(

    # Dimension foreign keys
    "ReturnDateKey",
    "ProductKey",
    "TerritoryKey",

    # Measures
    "ReturnQuantity",
    "UnitPrice",
    "UnitCost",
    "EstimatedReturnAmount",
    "EstimatedReturnCost",
    "EstimatedReturnProfit"
)

fact_returns = add_gold_metadata(
    fact_returns,
    gold_batch_id
)

# COMMAND ----------

def validate_fact(df,source,qty,datekey,amount,cost,profit):
    bad = (F.col(qty).isNull() | (F.col(qty)<=0) | F.col(datekey).isNull() |
           F.col("UnitCost").isNull() | F.col("UnitPrice").isNull() |
           F.col(amount).isNull() | F.col(cost).isNull() | F.col(profit).isNull() |
           (F.col(amount)-F.col(cost)!=F.col(profit)))
    if qty=="OrderQuantity":
        bad = bad | F.col("CustomerSK").isNull()
    n, units, issues = df.select(F.count("*"),F.sum(qty),F.count(F.when(bad,1))).first()
    expected = source.select(F.count("*"),F.sum(qty)).first()
    if not n or issues or (n,units)!=tuple(expected):
        raise ValueError(f"{qty}: {n} rows, {units} units, {issues} bad rows, expected {tuple(expected)}")
    if df.join(territory_lookup,"TerritoryKey","left_anti").limit(1).count():
        raise ValueError("Unknown territory")
    if qty=="OrderQuantity" and df.select("SalesOrderLineKey").dropna().distinct().count()!=n:
        raise ValueError("Invalid sales line keys")
    print(qty,n,units)

def run_facts():
    validate_fact(fact_sales,sales_df,"OrderQuantity","OrderDateKey","SalesAmount","TotalCost","GrossProfit")
    validate_fact(fact_returns,returns_df,"ReturnQuantity","ReturnDateKey","EstimatedReturnAmount","EstimatedReturnCost","EstimatedReturnProfit")
    if mode=="apply":
        for name, df in [("fact_sales",fact_sales),("fact_returns",fact_returns)]:
            df.write.format("delta").mode("overwrite").saveAsTable(f"adventureworks.gold.{name}")
            print("Saved",name)
    else:
        print("Preview complete. No writes.")

run_facts()
