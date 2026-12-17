# Databricks notebook source
# MAGIC %md
# MAGIC # 03 Gold Dimensions
# MAGIC Run first. Use a stable Silver snapshot and one writer. Preview checks proposed rows. Apply merges customer history and replaces the other three dimensions.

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


customers_df = read_silver("customers")

products_df = read_silver("products")

categories_df = read_silver("product_categories")

subcategories_df = read_silver("product_subcategories")


territories_df = read_silver("territories")

calendar_df = read_silver("calendar")

# COMMAND ----------

dim_date = calendar_df.select(
    "DateKey",
    "Date",
    "Year",
    "Quarter",
    "QuarterName",
    "YearQuarter",
    "MonthNumber",
    "MonthName",
    "MonthShort",
    "MonthYear",
    "YearMonth",
    "YearMonthKey",
    "DayOfMonth",
    "DayOfWeek",
    "DayName",
    "DayOfYear",
    "WeekOfYear",
    "IsWeekend",
    "IsWeekday",
    "MonthStartDate",
    "MonthEndDate",
    "IsMonthEnd"
)

dim_territory = territories_df.select(
    "TerritoryKey",
    "Region",
    "Country",
    "Continent"
)

dim_territory = (
    dim_territory
    .withColumn(
        "TerritoryLabel",
        F.concat_ws(
            " - ",
            F.col("Country"),
            F.col("Region")
        )
    )
)

# COMMAND ----------

p = products_df.alias("p")

s = subcategories_df.alias("s")

c = categories_df.alias("c")

product_joined = (
    p
    .join(
        s,
        F.col("p.ProductSubcategoryKey") ==
        F.col("s.ProductSubcategoryKey"),
        "left"
    )
    .join(
        c,
        F.col("s.ProductCategoryKey") ==
        F.col("c.ProductCategoryKey"),
        "left"
    )
)

dim_product = product_joined.select(

    # Product identifiers
    F.col("p.ProductKey"),
    F.col("p.ProductSKU"),

    # Product hierarchy
    F.col("s.ProductCategoryKey"),
    F.col("c.CategoryName"),

    F.col("p.ProductSubcategoryKey"),
    F.col("s.SubcategoryName"),

    # Product attributes
    F.col("p.ProductName"),
    F.col("p.ModelName"),
    F.col("p.ProductDescription"),
    F.col("p.ProductColor"),
    F.col("p.ProductSize"),
    F.col("p.ProductStyle"),

    # Financial attributes
    F.col("p.ProductCost"),
    F.col("p.ProductPrice")
)

dim_product_enriched = (
    dim_product

    .withColumn(
        "UnitProfit",
        (
            F.col("ProductPrice") -
            F.col("ProductCost")
        ).cast("decimal(19,4)")
    )

    .withColumn(
        "ProfitMarginPct",
        F.when(
            F.col("ProductPrice") > 0,
            F.round(
                (
                    F.col("UnitProfit") /
                    F.col("ProductPrice")
                ) * 100,
                2
            )
        )
    )

    .withColumn(
        "MarkupPct",
        F.when(
            F.col("ProductCost") > 0,
            F.round(
                (
                    F.col("UnitProfit") /
                    F.col("ProductCost")
                ) * 100,
                2
            )
        )
    )
)

# COMMAND ----------

dim_customer_base = customers_df.select(
    "CustomerKey",
    "Prefix",
    "FirstName",
    "LastName",
    "FullName",
    "BirthDate",
    "MaritalStatus",
    "Gender",
    "EmailAddress",
    "AnnualIncome",
    "TotalChildren",
    "EducationLevel",
    "Occupation",
    "HomeOwner",
    "DataQualityStatus"
)

dim_customer_enriched = (
    dim_customer_base

    .withColumn(
        "IncomeGroup",
        F.when(
            F.col("AnnualIncome").isNull(), "Unknown"
        )
        .when(
            F.col("AnnualIncome") < 40000, "Low Income"
        )
        .when(
            F.col("AnnualIncome") < 80000, "Middle Income"
        )
        .when(
            F.col("AnnualIncome") < 120000, "High Income"
        )
        .otherwise("Premium Income")
    )

    .withColumn(
        "HasChildren",
        F.col("TotalChildren") > 0
    )
)

scd_columns = [
    "Prefix",
    "FirstName",
    "LastName",
    "BirthDate",
    "MaritalStatus",
    "Gender",
    "EmailAddress",
    "AnnualIncome",
    "TotalChildren",
    "EducationLevel",
    "Occupation",
    "HomeOwner"
]

dim_customer_hashed = (
    dim_customer_enriched
    .withColumn(
        "RowHash",
        F.sha2(
            F.to_json(
                F.struct(
                    *[F.col(c) for c in scd_columns]
                ),
                options={"ignoreNullFields": "false"}
            ),
            256
        )
    )
)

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

from datetime import datetime, timezone

def prepare_customer_versions(df, batch_id, process_time):

    return (
        df

        .withColumn(
            "CustomerSK",
            F.sha2(
                F.concat_ws(
                    "|",
                    F.col("CustomerKey").cast("string"),
                    F.lit(batch_id)
                ),
                256
            )
        )

        .withColumn(
            "EffectiveFrom",
            F.lit(process_time).cast("timestamp")
        )

        .withColumn(
            "EffectiveTo",
            F.lit(None).cast("timestamp")
        )

        .withColumn(
            "IsCurrent",
            F.lit(True)
        )

        .withColumn(
            "_gold_processed_at",
            F.lit(process_time).cast("timestamp")
        )

        .withColumn(
            "_gold_batch_id",
            F.lit(batch_id)
        )
    )

def merge_customer_scd2(source_df, target_table):

    batch_id = gold_batch_id
    process_time = now

    # Validate incoming customer keys
    stats = source_df.select(
        F.count("*").alias("total"),
        F.countDistinct("CustomerKey").alias("unique_keys"),
        F.count(
            F.when(F.col("RowHash").isNull(), 1)
        ).alias("null_hashes")
    ).first()

    if stats["total"] == 0:
        raise ValueError("Empty customer source")

    if stats["total"] != stats["unique_keys"]:
        raise ValueError("Duplicate or null source keys")

    if stats["null_hashes"] > 0:
        raise ValueError("Missing source hashes")

    # Prepare incoming customer versions
    incoming = prepare_customer_versions(
        source_df,
        batch_id,
        process_time
    )

    # Read active customer records
    current_customers = (
        spark.table(target_table)
        .filter(F.col("IsCurrent") == True)
        .select("CustomerKey", "RowHash")
    )

    # Prevent multiple active versions
    duplicate_current = (
        current_customers
        .groupBy("CustomerKey")
        .count()
        .filter(F.col("count") > 1)
    )

    if duplicate_current.limit(1).count() > 0:
        raise ValueError("Multiple active customer versions")

    # Identify changed customers
    changed_customers = (
        incoming.alias("s")
        .join(
            current_customers.alias("t"),
            F.col("s.CustomerKey") == F.col("t.CustomerKey"),
            "inner"
        )
        .filter(
            ~F.col("s.RowHash").eqNullSafe(F.col("t.RowHash"))
        )
        .select("s.*")
    )

    # Stage all incoming customers
    stage_source = incoming.withColumn(
        "MergeKey",
        F.col("CustomerKey")
    )

    # Stage additional insert records for changed customers
    stage_changes = changed_customers.withColumn(
        "MergeKey",
        F.lit(None).cast("int")
    )

    staged_updates = stage_source.unionByName(stage_changes)

    staged_updates.createOrReplaceTempView(
        "customer_scd_staging"
    )

    # Generate explicit insert column mappings
    columns = incoming.columns

    insert_columns = ", ".join(
        f"`{c}`" for c in columns
    )

    insert_values = ", ".join(
        f"s.`{c}`" for c in columns
    )

    # Execute one atomic MERGE
    result = spark.sql(f"""
        MERGE INTO {target_table} AS t
        USING customer_scd_staging AS s

        ON t.CustomerKey = s.MergeKey
        AND t.IsCurrent = true

        WHEN MATCHED AND NOT (t.RowHash <=> s.RowHash)
        THEN UPDATE SET
            t.IsCurrent = false,
            t.EffectiveTo = s.EffectiveFrom

        WHEN NOT MATCHED
        THEN INSERT ({insert_columns})
        VALUES ({insert_values})
    """)

    print("SCD Type 2 merge completed")
    print("Batch ID:", batch_id)

    return result

# COMMAND ----------

customer_target = "adventureworks.gold.dim_customer"
plans = [
    ("dim_date",dim_date,"DateKey",calendar_df),
    ("dim_territory",dim_territory,"TerritoryKey",territories_df),
    ("dim_product",dim_product_enriched,"ProductKey",products_df),
    ("dim_customer",dim_customer_hashed,"CustomerKey",customers_df)
]

def validate_inputs():
    for name,df,key,source in plans:
        n, distinct = df.select(F.count("*"),F.countDistinct(key)).first()
        if not n or distinct != n or n != source.count():
            raise ValueError(f"{name}: count or key mismatch")
        print(name,n)
    p = dim_product_enriched
    if p.filter("CategoryName IS NULL OR SubcategoryName IS NULL OR ProductPrice IS NULL OR ProductCost IS NULL").limit(1).count() or p.select("ProductSKU").dropna().distinct().count()!=products_df.count():
        raise ValueError("Invalid product lookup or SKU")
    if dim_customer_hashed.filter("RowHash IS NULL OR NOT (DataQualityStatus <=> 'PASS')").limit(1).count():
        raise ValueError("Review Silver customer quality")
    if spark.catalog.tableExists(customer_target):
        old = spark.table(customer_target)
        if invalid_history(old).limit(1).count() or old.count()!=old.select("CustomerSK").distinct().count():
            raise ValueError("Invalid existing SCD history")
        active = old.filter("IsCurrent")
        if active.join(dim_customer_hashed,"CustomerKey","left_anti").limit(1).count():
            raise ValueError("Customer missing from snapshot. Resolve deletions before proceeding.")
        changes = dim_customer_hashed.alias("s").join(active.alias("t"),"CustomerKey").filter("s.RowHash <> t.RowHash")
        if changes.filter(F.col("t.EffectiveFrom") >= F.lit(now)).limit(1).count():
            raise ValueError("Out-of-order SCD timestamp")
        if old.filter(F.col("_gold_batch_id")==gold_batch_id).limit(1).count() and changes.limit(1).count():
            raise ValueError("Changed input requires a new run_id")
        print("Changed customers", changes.count(), "New customers",dim_customer_hashed.join(active,"CustomerKey","left_anti").count())

def run_dimensions():
    validate_inputs()
    if mode == "preview":
        print("Preview complete. No writes.")
        return
    if not spark.catalog.tableExists(customer_target):
        prepare_customer_versions(dim_customer_hashed,gold_batch_id,now).limit(0).write.format("delta").mode("error").saveAsTable(customer_target)
    merge_customer_scd2(dim_customer_hashed, customer_target)
    current = spark.table(customer_target)
    if invalid_history(current).limit(1).count():
        raise ValueError("Invalid customer intervals after merge")
    for name,df,key,source in plans[:3]:
        add_gold_metadata(df,gold_batch_id).write.format("delta").mode("overwrite").saveAsTable(f"adventureworks.gold.{name}")
    print("Four dimensions processed")

run_dimensions()
