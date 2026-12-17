# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.types import *
from pyspark.sql.window import Window

import uuid

# COMMAND ----------

spark.sql("USE CATALOG adventureworks")
spark.sql("USE SCHEMA gold")

# COMMAND ----------

display(spark.sql("""
SELECT
    current_catalog() AS catalog,
    current_schema() AS schema
"""))

# COMMAND ----------

catalog_name = "adventureworks"
silver_schema = "silver"
gold_schema = "gold"

gold_batch_id = str(uuid.uuid4())

print("Gold Batch ID:", gold_batch_id)

# COMMAND ----------

def read_silver(table_name):

    return spark.table(
        f"{catalog_name}.{silver_schema}.{table_name}"
    )

# COMMAND ----------

sales_df = read_silver("sales")

customers_df = read_silver("customers")

products_df = read_silver("products")

categories_df = read_silver("product_categories")

subcategories_df = read_silver("product_subcategories")

returns_df = read_silver("returns")

territories_df = read_silver("territories")

calendar_df = read_silver("calendar")

# COMMAND ----------

calendar_df.printSchema()

display(calendar_df.limit(5))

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

display(dim_date.limit(10))

# COMMAND ----------

display(
    dim_date.select(
        F.count("*").alias("Total_Records"),
        F.countDistinct("DateKey").alias("Unique_DateKeys"),
        F.countDistinct("Date").alias("Unique_Dates"),
        F.min("Date").alias("Start_Date"),
        F.max("Date").alias("End_Date")
    )
)

# COMMAND ----------

def add_gold_metadata(df, batch_id):

    return (
        df
        .withColumn(
            "_gold_processed_at",
            F.current_timestamp()
        )
        .withColumn(
            "_gold_batch_id",
            F.lit(batch_id)
        )
    )

# COMMAND ----------

def save_dimension(df, table_name, primary_key, expected_count):

    target_table = f"{catalog_name}.{gold_schema}.{table_name}"

    stats = df.select(
        F.count("*").alias("total"),
        F.countDistinct(primary_key).alias("unique_keys"),
        F.count(
            F.when(F.col(primary_key).isNull(), 1)
        ).alias("null_keys")
    ).first()

    if stats["total"] != expected_count:
        raise ValueError(f"Row count mismatch: {table_name}")

    if stats["null_keys"] > 0:
        raise ValueError(f"Null keys detected: {table_name}")

    if stats["total"] != stats["unique_keys"]:
        raise ValueError(f"Duplicate keys detected: {table_name}")

    (
        df.write
        .format("delta")
        .mode("overwrite")
        .saveAsTable(target_table)
    )

    print(f"Successfully saved: {target_table}")
    print(f"Records loaded: {stats['total']}")

# COMMAND ----------

dim_date = add_gold_metadata(
    dim_date,
    gold_batch_id
)

save_dimension(
    dim_date,
    "dim_date",
    "DateKey",
    calendar_df.count()
)

# COMMAND ----------

display(territories_df)

# COMMAND ----------

dim_territory = territories_df.select(
    "TerritoryKey",
    "Region",
    "Country",
    "Continent"
)

# COMMAND ----------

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

display(dim_territory)

# COMMAND ----------

dim_territory = add_gold_metadata(
    dim_territory,
    gold_batch_id
)

save_dimension(
    dim_territory,
    "dim_territory",
    "TerritoryKey",
    territories_df.count()
)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     'dim_date' AS Table_Name,
# MAGIC     COUNT(*) AS Total_Records,
# MAGIC     COUNT(DISTINCT DateKey) AS Unique_Keys
# MAGIC FROM adventureworks.gold.dim_date
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'dim_territory',
# MAGIC     COUNT(*),
# MAGIC     COUNT(DISTINCT TerritoryKey)
# MAGIC FROM adventureworks.gold.dim_territory;

# COMMAND ----------

display(
    products_df.select(
        F.count("*").alias("Total_Products"),
        F.countDistinct("ProductKey").alias("Unique_Products")
    )
)

display(
    subcategories_df.select(
        F.count("*").alias("Total_Subcategories"),
        F.countDistinct(
            "ProductSubcategoryKey"
        ).alias("Unique_Subcategories")
    )
)

display(
    categories_df.select(
        F.count("*").alias("Total_Categories"),
        F.countDistinct(
            "ProductCategoryKey"
        ).alias("Unique_Categories")
    )
)

# COMMAND ----------

p = products_df.alias("p")

s = subcategories_df.alias("s")

c = categories_df.alias("c")

# COMMAND ----------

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

# COMMAND ----------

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

display(dim_product.limit(10))

# COMMAND ----------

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

display(
    dim_product_enriched.select(
        "ProductName",
        "CategoryName",
        "ProductCost",
        "ProductPrice",
        "UnitProfit",
        "ProfitMarginPct",
        "MarkupPct"
    ).limit(15)
)

# COMMAND ----------

before_join = products_df.count()
after_join = dim_product_enriched.count()

print("Before join:", before_join)
print("After join:", after_join)
print("Difference:", after_join - before_join)

# COMMAND ----------

display(
    dim_product_enriched.select(

        F.count("*").alias("Total_Products"),

        F.countDistinct(
            "ProductKey"
        ).alias("Unique_Products"),

        F.countDistinct(
            "ProductSKU"
        ).alias("Unique_SKUs"),

        F.count(
            F.when(
                F.col("CategoryName").isNull(), 1
            )
        ).alias("Missing_Categories"),

        F.count(
            F.when(
                F.col("SubcategoryName").isNull(), 1
            )
        ).alias("Missing_Subcategories"),

        F.count(
            F.when(
                F.col("UnitProfit") < 0, 1
            )
        ).alias("Negative_Profit_Products"),

        F.count(
            F.when(
                F.col("ProfitMarginPct").isNull(), 1
            )
        ).alias("Undefined_Margins")
    )
)

# COMMAND ----------

display(
    dim_product_enriched
    .groupBy("CategoryName")
    .agg(
        F.count("*").alias("Total_Products"),

        F.countDistinct(
            "ProductSubcategoryKey"
        ).alias("Total_Subcategories"),

        F.round(
            F.avg("ProductCost"), 2
        ).alias("Average_Cost"),

        F.round(
            F.avg("ProductPrice"), 2
        ).alias("Average_Price"),

        F.round(
            F.avg("UnitProfit"), 2
        ).alias("Average_Unit_Profit")
    )
    .orderBy(F.desc("Total_Products"))
)

# COMMAND ----------

missing_hierarchy = dim_product_enriched.filter(
    F.col("CategoryName").isNull() |
    F.col("SubcategoryName").isNull()
)

if missing_hierarchy.count() > 0:
    raise ValueError("Missing product hierarchy")

if before_join != after_join:
    raise ValueError("Join row count mismatch")

if dim_product_enriched.select(
    "ProductSKU"
).distinct().count() != before_join:
    raise ValueError("Duplicate product SKUs")

dim_product_gold = add_gold_metadata(
    dim_product_enriched,
    gold_batch_id
)

save_dimension(
    dim_product_gold,
    "dim_product",
    "ProductKey",
    products_df.count()
)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     CategoryName,
# MAGIC     COUNT(*) AS Total_Products,
# MAGIC     COUNT(DISTINCT SubcategoryName) AS Total_Subcategories,
# MAGIC     MIN(ProductPrice) AS Min_Price,
# MAGIC     MAX(ProductPrice) AS Max_Price,
# MAGIC     ROUND(AVG(UnitProfit), 2) AS Avg_Unit_Profit
# MAGIC FROM adventureworks.gold.dim_product
# MAGIC GROUP BY CategoryName
# MAGIC ORDER BY Total_Products DESC;

# COMMAND ----------

customers_df.printSchema()

display(customers_df.limit(5))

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

display(dim_customer_base.limit(10))

# COMMAND ----------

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

# COMMAND ----------

display(
    dim_customer_enriched
    .groupBy("IncomeGroup")
    .agg(
        F.count("*").alias("Total_Customers"),

        F.min("AnnualIncome").alias("Min_Income"),

        F.max("AnnualIncome").alias("Max_Income"),

        F.round(
            F.avg("AnnualIncome"), 2
        ).alias("Average_Income")
    )
    .orderBy("Min_Income")
)

# COMMAND ----------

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

# COMMAND ----------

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

display(
    dim_customer_hashed.select(
        "CustomerKey",
        "FullName",
        "AnnualIncome",
        "Occupation",
        "RowHash"
    ).limit(10)
)

# COMMAND ----------

display(
    dim_customer_hashed.select(

        F.count("*").alias("Total_Customers"),

        F.countDistinct(
            "CustomerKey"
        ).alias("Unique_Customers"),

        F.count(
            F.when(F.col("CustomerKey").isNull(), 1)
        ).alias("Null_Keys"),

        F.count(
            F.when(F.col("RowHash").isNull(), 1)
        ).alias("Missing_Hashes")
    )
)

# COMMAND ----------

customer_stats = dim_customer_hashed.select(
    F.count("*").alias("total"),
    F.countDistinct("CustomerKey").alias("unique_keys"),
    F.count(
        F.when(F.col("RowHash").isNull(), 1)
    ).alias("null_hashes")
).first()

if customer_stats["total"] == 0:
    raise ValueError("Empty customer source")

if customer_stats["total"] != customer_stats["unique_keys"]:
    raise ValueError("Duplicate or null customer keys")

if customer_stats["null_hashes"] > 0:
    raise ValueError("Missing row hashes")

print("Customer source validation passed")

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

# COMMAND ----------

customer_target = "adventureworks.gold.dim_customer"

customer_template = prepare_customer_versions(
    dim_customer_hashed,
    gold_batch_id,
    datetime.now(timezone.utc)
)

if not spark.catalog.tableExists(customer_target):

    (
        customer_template.limit(0)
        .write
        .format("delta")
        .mode("error")
        .saveAsTable(customer_target)
    )

    print("Empty DimCustomer table created")

else:
    print("DimCustomer already exists")

# COMMAND ----------

def merge_customer_scd2(source_df, target_table):

    batch_id = str(uuid.uuid4())
    process_time = datetime.now(timezone.utc)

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

merge_result = merge_customer_scd2(
    dim_customer_hashed,
    "adventureworks.gold.dim_customer"
)

display(merge_result)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS Total_Records,
# MAGIC
# MAGIC     COUNT(DISTINCT CustomerKey) AS Unique_Customers,
# MAGIC
# MAGIC     COUNT(DISTINCT CustomerSK) AS Unique_Surrogate_Keys,
# MAGIC
# MAGIC     COUNT_IF(IsCurrent = true) AS Active_Records,
# MAGIC
# MAGIC     COUNT_IF(IsCurrent = false) AS Historical_Records,
# MAGIC
# MAGIC     COUNT_IF(EffectiveTo IS NULL) AS Open_Records
# MAGIC
# MAGIC FROM adventureworks.gold.dim_customer;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     CustomerKey,
# MAGIC     CustomerSK,
# MAGIC     FullName,
# MAGIC     AnnualIncome,
# MAGIC     IncomeGroup,
# MAGIC     EffectiveFrom,
# MAGIC     EffectiveTo,
# MAGIC     IsCurrent,
# MAGIC     RowHash
# MAGIC FROM adventureworks.gold.dim_customer
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     CustomerKey,
# MAGIC     COUNT_IF(IsCurrent = true) AS ActiveVersions
# MAGIC FROM adventureworks.gold.dim_customer
# MAGIC GROUP BY CustomerKey
# MAGIC HAVING COUNT_IF(IsCurrent = true) <> 1;

# COMMAND ----------

display(
    merge_customer_scd2(
        dim_customer_hashed,
        "adventureworks.gold.dim_customer"
    )
)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS Total_Records,
# MAGIC     COUNT_IF(IsCurrent) AS Active_Records,
# MAGIC     COUNT_IF(NOT IsCurrent) AS Historical_Records
# MAGIC FROM adventureworks.gold.dim_customer;

# COMMAND ----------

test_customers = (
    dim_customer_hashed
    .orderBy("CustomerKey")
    .limit(5)
)

display(
    test_customers.select(
        "CustomerKey",
        "FullName",
        "AnnualIncome",
        "IncomeGroup",
        "RowHash"
    )
)

# COMMAND ----------

test_target = "adventureworks.audit.dim_customer_scd_test"

test_template = prepare_customer_versions(
    test_customers,
    str(uuid.uuid4()),
    datetime.now(timezone.utc)
)

(
    test_template.limit(0)
    .write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(test_target)
)

# COMMAND ----------

display(
    merge_customer_scd2(
        test_customers,
        test_target
    )
)

# COMMAND ----------

modified_customers = (
    test_customers

    .withColumn(
        "AnnualIncome",
        F.when(
            F.col("CustomerKey") == 11000,
            F.col("AnnualIncome") + 20000
        )
        .otherwise(F.col("AnnualIncome"))
        .cast("decimal(12,2)")
    )
)

# COMMAND ----------

modified_customers = (
    modified_customers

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

comparison = (
    test_customers.alias("old")
    .join(
        modified_customers.alias("new"),
        "CustomerKey"
    )
    .select(
        "CustomerKey",

        F.col("old.AnnualIncome").alias("OldIncome"),

        F.col("new.AnnualIncome").alias("NewIncome"),

        F.when(
            F.col("old.RowHash") != F.col("new.RowHash"),
            "CHANGED"
        ).otherwise("UNCHANGED").alias("Status")
    )
)

display(comparison)

# COMMAND ----------

display(
    merge_customer_scd2(
        modified_customers,
        test_target
    )
)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     CustomerKey,
# MAGIC     CustomerSK,
# MAGIC     FullName,
# MAGIC     AnnualIncome,
# MAGIC     EffectiveFrom,
# MAGIC     EffectiveTo,
# MAGIC     IsCurrent
# MAGIC FROM adventureworks.audit.dim_customer_scd_test
# MAGIC WHERE CustomerKey = 11000
# MAGIC ORDER BY EffectiveFrom;

# COMMAND ----------

new_customer = (
    dim_customer_hashed
    .join(
        test_customers.select("CustomerKey"),
        on="CustomerKey",
        how="left_anti"
    )
    .orderBy("CustomerKey")
    .limit(1)
)

updated_snapshot = modified_customers.unionByName(
    new_customer
)

display(
    merge_customer_scd2(
        updated_snapshot,
        test_target
    )
)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS Total_Records,
# MAGIC
# MAGIC     COUNT(DISTINCT CustomerKey) AS Unique_Customers,
# MAGIC
# MAGIC     COUNT(DISTINCT CustomerSK) AS Unique_Surrogate_Keys,
# MAGIC
# MAGIC     COUNT_IF(IsCurrent) AS Active_Records,
# MAGIC
# MAGIC     COUNT_IF(NOT IsCurrent) AS Historical_Records
# MAGIC
# MAGIC FROM adventureworks.audit.dim_customer_scd_test;

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY adventureworks.audit.dim_customer_scd_test;

# COMMAND ----------

def read_gold(table_name):

    return spark.table(
        f"{catalog_name}.{gold_schema}.{table_name}"
    )

# COMMAND ----------

dim_customer_df = read_gold("dim_customer")

dim_product_df = read_gold("dim_product")

dim_date_df = read_gold("dim_date")

dim_territory_df = read_gold("dim_territory")

sales_df = read_silver("sales")

# COMMAND ----------

customer_window = (
    Window
    .partitionBy("CustomerKey")
    .orderBy(
        F.col("EffectiveFrom").asc(),
        F.col("CustomerSK").asc()
    )
)

customer_lookup = (
    dim_customer_df

    .withColumn(
        "RowNumber",
        F.row_number().over(customer_window)
    )

    .filter(F.col("RowNumber") == 1)

    .select(
        "CustomerKey",
        "CustomerSK"
    )
)

display(customer_lookup.limit(10))

# COMMAND ----------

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

# COMMAND ----------

sales_joined = (
    sales_df

    .join(
        customer_lookup,
        on="CustomerKey",
        how="left"
    )

    .join(
        product_lookup,
        on="ProductKey",
        how="left"
    )

    .join(
        date_lookup,
        on="OrderDate",
        how="left"
    )
)

display(sales_joined.limit(10))

# COMMAND ----------

before_join = sales_df.count()
after_join = sales_joined.count()

print("Before join:", before_join)
print("After join:", after_join)
print("Difference:", after_join - before_join)

if before_join != after_join:
    raise ValueError("Unexpected join cardinality")

# COMMAND ----------

missing_lookups = sales_joined.filter(
    F.col("CustomerSK").isNull() |
    F.col("OrderDateKey").isNull() |
    F.col("UnitPrice").isNull() |
    F.col("UnitCost").isNull()
)

invalid_territories = sales_joined.join(
    territory_lookup,
    on="TerritoryKey",
    how="left_anti"
)

print("Missing dimension lookups:", missing_lookups.count())

print("Invalid territories:", invalid_territories.count())

# COMMAND ----------

missing_lookups = sales_joined.filter(
    F.col("CustomerSK").isNull() |
    F.col("OrderDateKey").isNull() |
    F.col("UnitPrice").isNull() |
    F.col("UnitCost").isNull()
)

invalid_territories = sales_joined.join(
    territory_lookup,
    on="TerritoryKey",
    how="left_anti"
)

print("Missing dimension lookups:", missing_lookups.count())

print("Invalid territories:", invalid_territories.count())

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

# COMMAND ----------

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

fact_sales.printSchema()

# COMMAND ----------

display(
    fact_sales.select(

        F.count("*").alias("Total_Order_Lines"),

        F.countDistinct(
            "SalesOrderLineKey"
        ).alias("Unique_Order_Lines"),

        F.countDistinct(
            "OrderNumber"
        ).alias("Total_Orders"),

        F.sum("OrderQuantity").alias("Total_Units"),

        F.round(
            F.sum("SalesAmount"), 2
        ).alias("Total_Revenue"),

        F.round(
            F.sum("TotalCost"), 2
        ).alias("Total_Cost"),

        F.round(
            F.sum("GrossProfit"), 2
        ).alias("Total_Profit"),

        F.round(
            F.sum("GrossProfit") /
            F.sum("SalesAmount") * 100,
            2
        ).alias("Profit_Margin_Pct")
    )
)

# COMMAND ----------

fact_stats = fact_sales.select(
    F.count("*").alias("rows"),
    F.countDistinct("SalesOrderLineKey").alias("unique_lines"),
    F.sum("OrderQuantity").alias("units"),
    F.sum("SalesAmount").alias("revenue"),
    F.sum("TotalCost").alias("cost"),
    F.sum("GrossProfit").alias("profit")
).first()

source_units = sales_df.select(
    F.sum("OrderQuantity")
).first()[0]

if fact_stats["rows"] != sales_df.count():
    raise ValueError("Record count mismatch")

if fact_stats["rows"] != fact_stats["unique_lines"]:
    raise ValueError("Duplicate or null sales line keys")

if fact_stats["units"] != source_units:
    raise ValueError("Quantity mismatch")

if missing_lookups.count() > 0:
    raise ValueError("Missing dimension lookups")

if invalid_territories.count() > 0:
    raise ValueError("Invalid territory references")

if fact_stats["revenue"] - fact_stats["cost"] != fact_stats["profit"]:
    raise ValueError("Financial reconciliation failed")

(
    fact_sales.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("adventureworks.gold.fact_sales")
)

print("FactSales successfully created")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS Total_Order_Lines,
# MAGIC     COUNT(DISTINCT OrderNumber) AS Total_Orders,
# MAGIC     SUM(OrderQuantity) AS Total_Units,
# MAGIC     ROUND(SUM(SalesAmount), 2) AS Total_Revenue,
# MAGIC     ROUND(SUM(TotalCost), 2) AS Total_Cost,
# MAGIC     ROUND(SUM(GrossProfit), 2) AS Total_Profit,
# MAGIC     ROUND(
# MAGIC         SUM(GrossProfit) / SUM(SalesAmount) * 100, 2
# MAGIC     ) AS Profit_Margin_Pct
# MAGIC FROM adventureworks.gold.fact_sales;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     p.CategoryName,
# MAGIC
# MAGIC     SUM(f.OrderQuantity) AS Units_Sold,
# MAGIC
# MAGIC     ROUND(SUM(f.SalesAmount), 2) AS Revenue,
# MAGIC
# MAGIC     ROUND(SUM(f.TotalCost), 2) AS Total_Cost,
# MAGIC
# MAGIC     ROUND(SUM(f.GrossProfit), 2) AS Gross_Profit,
# MAGIC
# MAGIC     ROUND(
# MAGIC         SUM(f.GrossProfit) /
# MAGIC         SUM(f.SalesAmount) * 100, 2
# MAGIC     ) AS Profit_Margin_Pct
# MAGIC
# MAGIC FROM adventureworks.gold.fact_sales f
# MAGIC
# MAGIC INNER JOIN adventureworks.gold.dim_product p
# MAGIC     ON f.ProductKey = p.ProductKey
# MAGIC
# MAGIC GROUP BY p.CategoryName
# MAGIC
# MAGIC ORDER BY Revenue DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     p.CategoryName,
# MAGIC     COUNT(DISTINCT p.ProductKey) AS Total_Products,
# MAGIC     COUNT(DISTINCT f.ProductKey) AS Products_Sold,
# MAGIC     COUNT(DISTINCT p.ProductKey)
# MAGIC         - COUNT(DISTINCT f.ProductKey) AS Unsold_Products,
# MAGIC     COALESCE(SUM(f.OrderQuantity), 0) AS Units_Sold
# MAGIC FROM adventureworks.gold.dim_product p
# MAGIC
# MAGIC LEFT JOIN adventureworks.gold.fact_sales f
# MAGIC     ON p.ProductKey = f.ProductKey
# MAGIC
# MAGIC GROUP BY p.CategoryName
# MAGIC ORDER BY Total_Products DESC;

# COMMAND ----------

returns_df = read_silver("returns")

return_date_lookup = dim_date_df.select(
    F.col("Date").alias("ReturnDate"),
    F.col("DateKey").alias("ReturnDateKey")
)

display(returns_df.limit(10))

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

display(returns_joined.limit(10))

# COMMAND ----------

returns_before = returns_df.count()
returns_after = returns_joined.count()

print("Before join:", returns_before)
print("After join:", returns_after)
print("Difference:", returns_after - returns_before)

# COMMAND ----------

missing_return_lookups = returns_joined.filter(
    F.col("ReturnDateKey").isNull() |
    F.col("ProductKey").isNull() |
    F.col("UnitPrice").isNull() |
    F.col("UnitCost").isNull()
)

invalid_return_territories = returns_joined.join(
    territory_lookup,
    on="TerritoryKey",
    how="left_anti"
)

print(
    "Missing dimension lookups:",
    missing_return_lookups.count()
)

print(
    "Invalid territories:",
    invalid_return_territories.count()
)

# COMMAND ----------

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

display(returns_calculated.limit(10))

# COMMAND ----------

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

fact_returns.printSchema()

# COMMAND ----------

return_stats = fact_returns.select(

    F.count("*").alias("records"),

    F.sum("ReturnQuantity").alias("units"),

    F.sum("EstimatedReturnAmount").alias("amount"),

    F.sum("EstimatedReturnCost").alias("cost"),

    F.sum("EstimatedReturnProfit").alias("profit")

).first()

source_return_units = returns_df.select(
    F.sum("ReturnQuantity")
).first()[0]

if return_stats["records"] != returns_df.count():
    raise ValueError("Return record count mismatch")

if return_stats["units"] != source_return_units:
    raise ValueError("Return quantity mismatch")

if missing_return_lookups.count() > 0:
    raise ValueError("Missing dimension lookups")

if invalid_return_territories.count() > 0:
    raise ValueError("Invalid territory references")

if (
    return_stats["amount"] - return_stats["cost"]
    != return_stats["profit"]
):
    raise ValueError("Financial reconciliation failed")

(
    fact_returns.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("adventureworks.gold.fact_returns")
)

print("FactReturns successfully created")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS Total_Return_Records,
# MAGIC
# MAGIC     SUM(ReturnQuantity) AS Total_Units_Returned,
# MAGIC
# MAGIC     COUNT(DISTINCT ProductKey) AS Products_Returned,
# MAGIC
# MAGIC     ROUND(
# MAGIC         SUM(EstimatedReturnAmount), 2
# MAGIC     ) AS Estimated_Return_Amount,
# MAGIC
# MAGIC     ROUND(
# MAGIC         SUM(EstimatedReturnCost), 2
# MAGIC     ) AS Estimated_Return_Cost,
# MAGIC
# MAGIC     ROUND(
# MAGIC         SUM(EstimatedReturnProfit), 2
# MAGIC     ) AS Estimated_Return_Profit
# MAGIC
# MAGIC FROM adventureworks.gold.fact_returns;

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH sales_summary AS (
# MAGIC
# MAGIC     SELECT
# MAGIC         SUM(OrderQuantity) AS Units_Sold,
# MAGIC         SUM(SalesAmount) AS Revenue,
# MAGIC         SUM(GrossProfit) AS Gross_Profit
# MAGIC     FROM adventureworks.gold.fact_sales
# MAGIC
# MAGIC ),
# MAGIC
# MAGIC returns_summary AS (
# MAGIC
# MAGIC     SELECT
# MAGIC         SUM(ReturnQuantity) AS Units_Returned,
# MAGIC         SUM(EstimatedReturnAmount) AS Return_Amount
# MAGIC     FROM adventureworks.gold.fact_returns
# MAGIC
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     s.Units_Sold,
# MAGIC     r.Units_Returned,
# MAGIC
# MAGIC     ROUND(
# MAGIC         r.Units_Returned * 100.0 / s.Units_Sold, 2
# MAGIC     ) AS Return_Rate_Pct,
# MAGIC
# MAGIC     ROUND(s.Revenue, 2) AS Estimated_Revenue,
# MAGIC
# MAGIC     ROUND(r.Return_Amount, 2) AS Estimated_Return_Value,
# MAGIC
# MAGIC     ROUND(
# MAGIC         s.Revenue - r.Return_Amount, 2
# MAGIC     ) AS Estimated_Net_Revenue
# MAGIC
# MAGIC FROM sales_summary s
# MAGIC CROSS JOIN returns_summary r;

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH sales AS (
# MAGIC
# MAGIC     SELECT
# MAGIC         p.CategoryName,
# MAGIC         SUM(f.OrderQuantity) AS Units_Sold
# MAGIC
# MAGIC     FROM adventureworks.gold.fact_sales f
# MAGIC
# MAGIC     JOIN adventureworks.gold.dim_product p
# MAGIC         ON f.ProductKey = p.ProductKey
# MAGIC
# MAGIC     GROUP BY p.CategoryName
# MAGIC
# MAGIC ),
# MAGIC
# MAGIC returns AS (
# MAGIC
# MAGIC     SELECT
# MAGIC         p.CategoryName,
# MAGIC         SUM(r.ReturnQuantity) AS Units_Returned
# MAGIC
# MAGIC     FROM adventureworks.gold.fact_returns r
# MAGIC
# MAGIC     JOIN adventureworks.gold.dim_product p
# MAGIC         ON r.ProductKey = p.ProductKey
# MAGIC
# MAGIC     GROUP BY p.CategoryName
# MAGIC
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     COALESCE(s.CategoryName, r.CategoryName) AS CategoryName,
# MAGIC
# MAGIC     COALESCE(s.Units_Sold, 0) AS Units_Sold,
# MAGIC
# MAGIC     COALESCE(r.Units_Returned, 0) AS Units_Returned,
# MAGIC
# MAGIC     ROUND(
# MAGIC         TRY_DIVIDE(
# MAGIC             COALESCE(r.Units_Returned, 0) * 100.0,
# MAGIC             s.Units_Sold
# MAGIC         ), 2
# MAGIC     ) AS Return_Rate_Pct
# MAGIC
# MAGIC FROM sales s
# MAGIC
# MAGIC FULL OUTER JOIN returns r
# MAGIC     ON s.CategoryName = r.CategoryName
# MAGIC
# MAGIC ORDER BY Return_Rate_Pct DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH sales AS (
# MAGIC
# MAGIC     SELECT
# MAGIC         p.CategoryName,
# MAGIC         SUM(f.OrderQuantity) AS Units_Sold
# MAGIC
# MAGIC     FROM adventureworks.gold.fact_sales f
# MAGIC
# MAGIC     JOIN adventureworks.gold.dim_product p
# MAGIC         ON f.ProductKey = p.ProductKey
# MAGIC
# MAGIC     GROUP BY p.CategoryName
# MAGIC
# MAGIC ),
# MAGIC
# MAGIC returns AS (
# MAGIC
# MAGIC     SELECT
# MAGIC         p.CategoryName,
# MAGIC         SUM(r.ReturnQuantity) AS Units_Returned
# MAGIC
# MAGIC     FROM adventureworks.gold.fact_returns r
# MAGIC
# MAGIC     JOIN adventureworks.gold.dim_product p
# MAGIC         ON r.ProductKey = p.ProductKey
# MAGIC
# MAGIC     GROUP BY p.CategoryName
# MAGIC
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     COALESCE(s.CategoryName, r.CategoryName) AS CategoryName,
# MAGIC
# MAGIC     COALESCE(s.Units_Sold, 0) AS Units_Sold,
# MAGIC
# MAGIC     COALESCE(r.Units_Returned, 0) AS Units_Returned,
# MAGIC
# MAGIC     ROUND(
# MAGIC         TRY_DIVIDE(
# MAGIC             COALESCE(r.Units_Returned, 0) * 100.0,
# MAGIC             s.Units_Sold
# MAGIC         ), 2
# MAGIC     ) AS Return_Rate_Pct
# MAGIC
# MAGIC FROM sales s
# MAGIC
# MAGIC FULL OUTER JOIN returns r
# MAGIC     ON s.CategoryName = r.CategoryName
# MAGIC
# MAGIC ORDER BY Return_Rate_Pct DESC;

# COMMAND ----------

gold_mapping = {
    "dim_date": "calendar",
    "dim_territory": "territories",
    "dim_product": "products",
    "dim_customer": "customers",
    "fact_sales": "sales",
    "fact_returns": "returns"
}

# COMMAND ----------

gold_results = []

for gold_table, silver_table in gold_mapping.items():

    silver_count = read_silver(silver_table).count()

    gold_df = read_gold(gold_table)

    # Count only active SCD Type 2 records
    if gold_table == "dim_customer":
        gold_df = gold_df.filter(F.col("IsCurrent"))

    gold_count = gold_df.count()

    difference = silver_count - gold_count

    status = "PASS" if difference == 0 else "FAIL"

    gold_results.append((
        gold_table,
        silver_count,
        gold_count,
        difference,
        status
    ))

gold_validation_df = spark.createDataFrame(
    gold_results,
    [
        "table_name",
        "silver_count",
        "gold_count",
        "difference",
        "status"
    ]
)

display(gold_validation_df)

# COMMAND ----------

def validate_foreign_key(
    fact_table,
    dimension_table,
    fact_key,
    dimension_key
):

    fact_df = read_gold(fact_table)
    dimension_df = read_gold(dimension_table)

    orphan_count = fact_df.join(
        dimension_df,
        fact_df[fact_key] == dimension_df[dimension_key],
        "left_anti"
    ).count()

    return (
        fact_table,
        dimension_table,
        fact_key,
        orphan_count,
        "PASS" if orphan_count == 0 else "FAIL"
    )

# COMMAND ----------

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

fk_results = [
    validate_foreign_key(*relationship)
    for relationship in relationships
]

fk_validation_df = spark.createDataFrame(
    fk_results,
    [
        "fact_table",
        "dimension_table",
        "foreign_key",
        "orphan_count",
        "status"
    ]
)

display(fk_validation_df)

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS adventureworks.audit.gold_validation_log
# MAGIC (
# MAGIC     validation_run_id STRING,
# MAGIC     gold_batch_id STRING,
# MAGIC     check_type STRING,
# MAGIC     table_name STRING,
# MAGIC     check_name STRING,
# MAGIC     expected_value BIGINT,
# MAGIC     actual_value BIGINT,
# MAGIC     status STRING,
# MAGIC     validation_timestamp TIMESTAMP
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

gold_validation_run_id = str(uuid.uuid4())

row_checks = gold_validation_df.select(
    F.lit("ROW_COUNT").alias("check_type"),
    "table_name",
    F.lit("Silver vs Gold").alias("check_name"),
    F.col("silver_count").alias("expected_value"),
    F.col("gold_count").alias("actual_value"),
    "status"
)

fk_checks = fk_validation_df.select(
    F.lit("FOREIGN_KEY").alias("check_type"),
    F.col("fact_table").alias("table_name"),

    F.concat_ws(
        " -> ",
        "foreign_key",
        "dimension_table"
    ).alias("check_name"),

    F.lit(0).cast("long").alias("expected_value"),
    F.col("orphan_count").alias("actual_value"),
    "status"
)

# COMMAND ----------

gold_audit_df = (
    row_checks
    .unionByName(fk_checks)

    .withColumn(
        "validation_run_id",
        F.lit(gold_validation_run_id)
    )

    .withColumn(
        "gold_batch_id",
        F.lit(gold_batch_id)
    )

    .withColumn(
        "validation_timestamp",
        F.current_timestamp()
    )
)

display(gold_audit_df)

# COMMAND ----------

gold_audit_df.createOrReplaceTempView(
    "gold_audit_temp"
)

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO adventureworks.audit.gold_validation_log AS t
# MAGIC
# MAGIC USING gold_audit_temp AS s
# MAGIC
# MAGIC ON t.validation_run_id = s.validation_run_id
# MAGIC AND t.table_name = s.table_name
# MAGIC AND t.check_type = s.check_type
# MAGIC AND t.check_name = s.check_name
# MAGIC
# MAGIC WHEN NOT MATCHED THEN INSERT *;

# COMMAND ----------

failed_checks = gold_audit_df.filter(
    F.col("status") == "FAIL"
)

total_checks = gold_audit_df.count()
failed_count = failed_checks.count()

if total_checks != 13:
    raise ValueError("Incomplete Gold validation")

if failed_count > 0:

    display(failed_checks)

    raise ValueError(
        f"Gold validation failed: {failed_count} checks failed"
    )

print("Gold validation successful")
print(f"Total checks: {total_checks}")
print(f"Passed checks: {total_checks - failed_count}")
print(f"Failed checks: {failed_count}")
print("Gold layer ready for downstream processing")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     validation_run_id,
# MAGIC     check_type,
# MAGIC     COUNT(*) AS Total_Checks,
# MAGIC     COUNT_IF(status = 'PASS') AS Passed,
# MAGIC     COUNT_IF(status = 'FAIL') AS Failed,
# MAGIC     MAX(validation_timestamp) AS Execution_Time
# MAGIC FROM adventureworks.audit.gold_validation_log
# MAGIC GROUP BY
# MAGIC     validation_run_id,
# MAGIC     check_type
# MAGIC ORDER BY Execution_Time DESC;