# Databricks notebook source
# MAGIC %md
# MAGIC # AdventureWorks • Silver refresh
# MAGIC Run after Bronze finishes. Preview reads the ten existing Bronze tables and validates the eight
# MAGIC proposed outputs without writes. Apply replaces all eight Silver snapshots and logs counts.
# MAGIC Keep Bronze stable throughout. Each Delta write commits independently. If any task fails,
# MAGIC stop downstream jobs and rerun after fixing the cause. Use a unique run_id per snapshot.

# COMMAND ----------

from pyspark.sql import functions as F
from datetime import datetime, timezone
import uuid

dbutils.widgets.dropdown("mode", "preview", ["preview", "apply"])
dbutils.widgets.text("run_id", "")
mode = dbutils.widgets.get("mode")
if mode not in ("preview", "apply"):
    raise ValueError("Invalid mode")
batch = dbutils.widgets.get("run_id").strip() or str(uuid.uuid4())
processed = datetime.now(timezone.utc)
catalog = "adventureworks"

def bronze(name):
    return spark.table(f"{catalog}.bronze.{name}")

sales_df = bronze("sales_2015").unionByName(bronze("sales_2016")).unionByName(bronze("sales_2017"))
customers_df = bronze("customers")
products_df = bronze("products")
categories_df = bronze("product_categories")
subcategories_df = bronze("product_subcategories")
territories_df = bronze("territories")
returns_df = bronze("returns")
calendar_df = bronze("calendar")
print(mode, batch)


# COMMAND ----------

# Sales

sales_typed = (
    sales_df

    # Date conversions
    .withColumn(
        "OrderDate",
        F.expr("try_to_timestamp(OrderDate, 'M/d/yyyy')").cast("date")
    )
    .withColumn(
        "StockDate",
        F.expr("try_to_timestamp(StockDate, 'M/d/yyyy')").cast("date")
    )

    # Integer conversions
    .withColumn(
        "ProductKey",
        F.expr("try_cast(ProductKey AS INT)")
    )
    .withColumn(
        "CustomerKey",
        F.expr("try_cast(CustomerKey AS INT)")
    )
    .withColumn(
        "TerritoryKey",
        F.expr("try_cast(TerritoryKey AS INT)")
    )
    .withColumn(
        "OrderLineItem",
        F.expr("try_cast(OrderLineItem AS INT)")
    )
    .withColumn(
        "OrderQuantity",
        F.expr("try_cast(OrderQuantity AS INT)")
    )

    # Standardize order number
    .withColumn("OrderNumber", F.trim(F.col("OrderNumber")))
)

sales_enriched = (
    sales_typed
    .withColumn(
        "SalesOrderLineKey",
        F.concat_ws(
            "-",
            F.col("OrderNumber"),
            F.col("OrderLineItem")
        )
    )
)

# COMMAND ----------

# Customers

customers_clean = (
    customers_df
    .fillna({
        "Prefix": "Unknown"
    })
)

customers_clean = (
    customers_clean

    # Gender standardization
    .withColumn(
        "Gender",
        F.when(F.col("Gender") == "M", "Male")
         .when(F.col("Gender") == "F", "Female")
         .when(F.col("Gender") == "NA", "Unknown")
         .otherwise(F.col("Gender"))
    )

    # Marital status
    .withColumn(
        "MaritalStatus",
        F.when(F.col("MaritalStatus") == "M", "Married")
         .when(F.col("MaritalStatus") == "S", "Single")
         .otherwise(F.col("MaritalStatus"))
    )

    # Home ownership
    .withColumn(
        "HomeOwner",
        F.when(F.col("HomeOwner") == "Y", True)
         .when(F.col("HomeOwner") == "N", False)
         .otherwise(F.lit(None).cast("boolean"))
    )
)

customers_typed = (
    customers_clean

    .withColumn(
        "CustomerKey",
        F.expr("try_cast(CustomerKey AS INT)")
    )

    .withColumn(
        "BirthDate",
        F.expr(
            "try_to_timestamp(BirthDate, 'M/d/yyyy')"
        ).cast("date")
    )

    .withColumn(
        "AnnualIncome",
        F.regexp_replace(
            F.trim(F.col("AnnualIncome")),
            r"[$,]",
            ""
        )
    )

    .withColumn(
        "AnnualIncome",
        F.expr("try_cast(AnnualIncome AS DECIMAL(12,2))")
    )

    .withColumn(
        "TotalChildren",
        F.expr("try_cast(TotalChildren AS INT)")
    )
)

customers_transformed = (
    customers_typed

    .withColumn("FirstName", F.trim("FirstName"))

    .withColumn("LastName", F.trim("LastName"))

    .withColumn("Prefix", F.initcap(F.trim("Prefix")))

    .withColumn(
        "EmailAddress",
        F.lower(F.trim("EmailAddress"))
    )

    .withColumn("EducationLevel", F.trim("EducationLevel"))

    .withColumn("Occupation", F.trim("Occupation"))

    .withColumn(
        "FullName",
        F.concat_ws(" ", "FirstName", "LastName")
    )
)

email_pattern = r"^[\p{L}\p{N}._%+-]+@[\p{L}\p{N}.-]+\.[\p{L}]{2,}$"

customers_validated = (
    customers_transformed

    .withColumn(
        "IsValidEmail",
        F.col("EmailAddress").rlike(email_pattern)
    )

    .withColumn(
        "IsValidIncome",
        F.col("AnnualIncome") >= 0
    )

    .withColumn(
        "IsValidBirthDate",
        F.col("BirthDate") <= F.current_date()
    )

    .withColumn(
        "IsValidChildrenCount",
        F.col("TotalChildren") >= 0
    )
)

customers_validated = (
    customers_validated
    .withColumn(
        "DataQualityStatus",
        F.when(
            F.col("IsValidEmail") &
            F.col("IsValidIncome") &
            F.col("IsValidBirthDate") &
            F.col("IsValidChildrenCount"),
            "PASS"
        ).otherwise("REVIEW")
    )
)

# COMMAND ----------

# Product hierarchy

products_clean = (
    products_df

    # Standardize product color
    .withColumn(
        "ProductColor",
        F.when(
            F.trim(F.col("ProductColor")) == "NA",
            "Unspecified"
        ).otherwise(F.trim(F.col("ProductColor")))
    )

    # Standardize product size
    .withColumn(
        "ProductSize",
        F.when(
            F.trim(F.col("ProductSize")) == "0",
            "Unspecified"
        ).otherwise(F.trim(F.col("ProductSize")))
    )

    # Standardize product style
    .withColumn(
        "ProductStyle",
        F.when(F.col("ProductStyle") == "U", "Unisex")
         .when(F.col("ProductStyle") == "M", "Men")
         .when(F.col("ProductStyle") == "W", "Women")
         .when(F.col("ProductStyle") == "0", "Unspecified")
         .otherwise(F.col("ProductStyle"))
    )

    # Clean text columns
    .withColumn("ProductSKU", F.trim("ProductSKU"))
    .withColumn("ProductName", F.trim("ProductName"))
    .withColumn("ModelName", F.trim("ModelName"))
    .withColumn("ProductDescription", F.trim("ProductDescription"))
)

products_typed = (
    products_clean

    .withColumn(
        "ProductKey",
        F.expr("try_cast(ProductKey AS INT)")
    )

    .withColumn(
        "ProductSubcategoryKey",
        F.expr("try_cast(ProductSubcategoryKey AS INT)")
    )

    .withColumn(
        "ProductCost",
        F.expr("try_cast(ProductCost AS DECIMAL(18,4))")
    )

    .withColumn(
        "ProductPrice",
        F.expr("try_cast(ProductPrice AS DECIMAL(18,4))")
    )
)

categories_silver = (
    categories_df

    .withColumn(
        "ProductCategoryKey",
        F.expr("try_cast(ProductCategoryKey AS INT)")
    )

    .withColumn(
        "CategoryName",
        F.trim("CategoryName")
    )
)

subcategories_silver = (
    subcategories_df

    .withColumn(
        "ProductSubcategoryKey",
        F.expr("try_cast(ProductSubcategoryKey AS INT)")
    )

    .withColumn(
        "ProductCategoryKey",
        F.expr("try_cast(ProductCategoryKey AS INT)")
    )

    .withColumn(
        "SubcategoryName",
        F.trim("SubcategoryName")
    )
)

# COMMAND ----------

# Returns and territories

returns_typed = (
    returns_df

    .withColumn(
        "ReturnDate",
        F.expr(
            "try_to_timestamp(ReturnDate, 'M/d/yyyy')"
        ).cast("date")
    )

    .withColumn(
        "TerritoryKey",
        F.expr("try_cast(TerritoryKey AS INT)")
    )

    .withColumn(
        "ProductKey",
        F.expr("try_cast(ProductKey AS INT)")
    )

    .withColumn(
        "ReturnQuantity",
        F.expr("try_cast(ReturnQuantity AS INT)")
    )
)

territories_clean = (
    territories_df

    .withColumnRenamed(
        "SalesTerritoryKey",
        "TerritoryKey"
    )

    .withColumn(
        "TerritoryKey",
        F.expr("try_cast(TerritoryKey AS INT)")
    )

    .withColumn("Region", F.trim("Region"))

    .withColumn("Country", F.trim("Country"))

    .withColumn("Continent", F.trim("Continent"))
)

# COMMAND ----------

# Calendar

calendar_clean = (
    calendar_df
    .withColumn(
        "Date",
        F.expr(
            "try_to_timestamp(`Date`, 'M/d/yyyy')"
        ).cast("date")
    )
)

calendar_enriched = (
    calendar_clean

    .withColumn(
        "DateKey",
        F.date_format("Date", "yyyyMMdd").cast("int")
    )

    .withColumn("Year", F.year("Date"))

    .withColumn("Quarter", F.quarter("Date"))

    .withColumn("MonthNumber", F.month("Date"))

    .withColumn(
        "MonthName",
        F.date_format("Date", "MMMM")
    )

    .withColumn(
        "MonthShort",
        F.date_format("Date", "MMM")
    )

    .withColumn("DayOfMonth", F.dayofmonth("Date"))

    .withColumn("DayOfWeek", F.dayofweek("Date"))

    .withColumn(
        "DayName",
        F.date_format("Date", "EEEE")
    )

    .withColumn("WeekOfYear", F.weekofyear("Date"))

    .withColumn("DayOfYear", F.dayofyear("Date"))

    .withColumn(
        "YearMonth",
        F.date_format("Date", "yyyy-MM")
    )

    .withColumn(
        "IsWeekend",
        F.dayofweek("Date").isin(1, 7)
    )
)

calendar_final = (
    calendar_enriched

    .withColumn(
        "QuarterName",
        F.concat(F.lit("Q"), F.col("Quarter"))
    )

    .withColumn(
        "YearQuarter",
        F.concat(
            F.col("Year"),
            F.lit("-Q"),
            F.col("Quarter")
        )
    )

    .withColumn(
        "MonthYear",
        F.date_format("Date", "MMM yyyy")
    )

    .withColumn(
        "YearMonthKey",
        F.date_format("Date", "yyyyMM").cast("int")
    )

    .withColumn(
        "MonthStartDate",
        F.trunc("Date", "month")
    )

    .withColumn(
        "MonthEndDate",
        F.last_day("Date")
    )

    .withColumn(
        "IsMonthEnd",
        F.col("Date") == F.last_day("Date")
    )

    .withColumn(
        "IsWeekday",
        ~F.col("IsWeekend")
    )
)

# COMMAND ----------

# Each tuple contains the source, output, primary key and valid-row condition.
# Preserve every return occurrence, including identical rows.
spec = {
    "product_categories": (categories_df, categories_silver, "ProductCategoryKey",
        "trim(CategoryName) <> ''"),
    "product_subcategories": (subcategories_df, subcategories_silver, "ProductSubcategoryKey",
        "trim(SubcategoryName) <> ''"),
    "products": (products_df, products_typed, "ProductKey",
        "ProductCost >= 0 AND ProductPrice >= 0 AND ProductSKU <> ''"),
    "customers": (customers_df, customers_validated, "CustomerKey",
        "DataQualityStatus = 'PASS' AND HomeOwner IS NOT NULL"),
    "territories": (territories_df, territories_clean, "TerritoryKey",
        "Region <> '' AND Country <> '' AND Continent <> ''"),
    "calendar": (calendar_df, calendar_final, "DateKey", "`Date` IS NOT NULL"),
    "sales": (sales_df, sales_enriched, "SalesOrderLineKey",
        "OrderNumber <> '' AND OrderLineItem IS NOT NULL AND OrderQuantity > 0 AND StockDate <= OrderDate"),
    "returns": (returns_df, returns_typed, None,
        "ReturnDate <= current_date() AND ReturnQuantity > 0 AND ProductKey > 0 AND TerritoryKey > 0")
}

def check_table(name, source, frame, key, valid):
    metrics = [F.count("*").alias("n"),
               F.count(F.when(~F.coalesce(F.expr(valid), F.lit(False)), 1)).alias("bad")]
    if key:
        metrics.append(F.countDistinct(key).alias("keys"))
    if name == "products":
        metrics.append(F.countDistinct("ProductSKU").alias("skus"))
    if name == "calendar":
        metrics.append((F.datediff(F.max("Date"), F.min("Date")) + 1).alias("span"))
    strings = [F.col(c) for c,t in frame.dtypes if t == "string" and not c.startswith("_")]
    metrics.append(F.count(F.when(F.concat_ws("|", *strings).contains("\ufffd"), 1)).alias("damaged"))
    s = frame.agg(*metrics).first().asDict()
    expected = source.count()
    if not expected or s["bad"] or s["damaged"] or any(
        s[k] != expected for k in ("n","keys","skus","span") if k in s
    ):
        raise ValueError(f"{name}: source={expected}, checks={s}")
    return expected

links = [
    ("products","ProductSubcategoryKey","product_subcategories","ProductSubcategoryKey"),
    ("product_subcategories","ProductCategoryKey","product_categories","ProductCategoryKey"),
    ("sales","CustomerKey","customers","CustomerKey"),
    ("sales","OrderDate","calendar","Date"),
    ("returns","ReturnDate","calendar","Date")
] + [(child,key,parent,key) for child in ("sales","returns")
     for key,parent in (("ProductKey","products"),("TerritoryKey","territories"))]

def preflight():
    counts = {name:check_table(name,*args) for name,args in spec.items()}
    for child,fk,parent,pk in links:
        keys = spec[parent][1].select(F.col(pk).alias(fk))
        missing = spec[child][1].select(fk).join(keys, fk, "left_anti")
        if missing.limit(1).count():
            raise ValueError(f"{child}.{fk} has missing references to {parent}.{pk}")
    print(f"{len(links)} relationship checks passed", counts)
    return counts


# COMMAND ----------

def publish(counts):
    log = f"{catalog}.audit.silver_validation_log"
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.audit")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {log} (
        validation_run_id STRING, table_name STRING, bronze_count BIGINT, silver_count BIGINT,
        difference BIGINT, status STRING, validation_timestamp TIMESTAMP) USING DELTA""")
    rows = []
    try:
        for name, expected in counts.items():
            target = f"{catalog}.silver.{name}"
            out = (spec[name][1].withColumn("_silver_processed_at", F.lit(processed).cast("timestamp"))
                   .withColumn("_silver_batch_id", F.lit(batch)))
            try:
                out.write.format("delta").mode("overwrite").saveAsTable(target)
                actual = spark.table(target).count()
            except Exception:
                rows.append((batch,name,expected,None,None,"ERROR"))
                raise
            rows.append((batch,name,expected,actual,expected-actual,"PASS" if expected==actual else "FAIL"))
            if actual != expected:
                raise ValueError(f"{name}: expected {expected}, saved {actual}")
    finally:
        if rows:
            audit = spark.createDataFrame(rows, """validation_run_id string, table_name string,
                bronze_count long, silver_count long, difference long, status string""")
            audit.withColumn("validation_timestamp", F.current_timestamp()).createOrReplaceTempView("aw_silver_checks")
            spark.sql(f"""MERGE INTO {log} t USING aw_silver_checks s
                ON t.validation_run_id = s.validation_run_id AND t.table_name = s.table_name
                WHEN MATCHED THEN UPDATE SET *
                WHEN NOT MATCHED THEN INSERT *""")
    print("Saved and reconciled", len(rows), "Silver tables")

# COMMAND ----------

counts = preflight()
if mode == "apply":
    publish(counts)
else:
    print("Preview passed. No data or audit tables were written.")
