# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.types import *
from pyspark.sql.window import Window

# COMMAND ----------

spark.sql("USE CATALOG adventureworks")
spark.sql("USE SCHEMA silver")

# COMMAND ----------

sales_2015 = spark.table("adventureworks.bronze.sales_2015")
sales_2016 = spark.table("adventureworks.bronze.sales_2016")
sales_2017 = spark.table("adventureworks.bronze.sales_2017")

# COMMAND ----------

display(sales_2015.limit(10))

# COMMAND ----------

sales_2015.printSchema()

# COMMAND ----------

print("2015:", sales_2015.count())
print("2016:", sales_2016.count())
print("2017:", sales_2017.count())

# COMMAND ----------

print(sales_2015.schema == sales_2016.schema)
print(sales_2016.schema == sales_2017.schema)

# COMMAND ----------

sales_df = (
    sales_2015
    .unionByName(sales_2016)
    .unionByName(sales_2017)
)

display(sales_df.limit(10))

# COMMAND ----------

before_count = (
    sales_2015.count()
    + sales_2016.count()
    + sales_2017.count()
)

after_count = sales_df.count()

print("Before union:", before_count)
print("After union:", after_count)

if before_count == after_count:
    print("Union validation passed")
else:
    print("Union validation failed")

# COMMAND ----------

before_count = (
    sales_2015.count()
    + sales_2016.count()
    + sales_2017.count()
)

after_count = sales_df.count()

print("Before union:", before_count)
print("After union:", after_count)

if before_count == after_count:
    print("Union validation passed")
else:
    print("Union validation failed")

# COMMAND ----------

null_check = sales_df.select([
    F.count(
        F.when(F.col(c).isNull(), c)
    ).alias(c)
    for c in sales_df.columns
])

display(null_check)

# COMMAND ----------

business_columns = [
    c for c in sales_df.columns
    if not c.startswith("_")
]

duplicate_count = (
    sales_df.count()
    - sales_df.dropDuplicates(business_columns).count()
)

print("Duplicate records:", duplicate_count)

# COMMAND ----------

duplicate_keys = (
    sales_df
    .groupBy("OrderNumber", "OrderLineItem")
    .count()
    .filter(F.col("count") > 1)
)

display(duplicate_keys)

print("Duplicate key groups:", duplicate_keys.count())


# COMMAND ----------

empty_check = sales_df.select([
    F.count(
        F.when(F.trim(F.col(c)) == "", 1)
    ).alias(c)
    for c in business_columns
])

display(empty_check)

# COMMAND ----------

display(
    sales_df.select(
        "OrderDate",
        "StockDate"
    ).limit(20)
)

# COMMAND ----------

display(
    sales_df
    .groupBy("OrderQuantity")
    .count()
    .orderBy("OrderQuantity")
)

# COMMAND ----------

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

# COMMAND ----------

sales_typed.printSchema()

# COMMAND ----------

display(sales_typed.limit(10))

# COMMAND ----------

conversion_check = sales_typed.select([
    F.count(
        F.when(F.col(c).isNull(), 1)
    ).alias(c)
    for c in sales_typed.columns
])

display(conversion_check)

# COMMAND ----------

display(
    sales_typed.select(
        F.min("OrderDate").alias("Min_OrderDate"),
        F.max("OrderDate").alias("Max_OrderDate"),
        F.min("StockDate").alias("Min_StockDate"),
        F.max("StockDate").alias("Max_StockDate")
    )
)

# COMMAND ----------

invalid_dates = sales_typed.filter(
    F.col("StockDate") > F.col("OrderDate")
)

print("Stock dates after order dates:", invalid_dates.count())

# COMMAND ----------

display(
    sales_typed.select(
        F.count("*").alias("Total_Records"),
        F.sum("OrderQuantity").alias("Total_Units"),
        F.min("OrderQuantity").alias("Min_Quantity"),
        F.max("OrderQuantity").alias("Max_Quantity")
    )
)

# COMMAND ----------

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

display(
    sales_enriched.select(
        "OrderNumber",
        "OrderLineItem",
        "SalesOrderLineKey"
    ).limit(10)
)

# COMMAND ----------

display(
    sales_enriched.select(
        F.count("*").alias("Total_Records"),
        F.countDistinct("SalesOrderLineKey").alias("Unique_Keys"),
        F.count(
            F.when(
                F.col("OrderNumber").isNull() |
                F.col("OrderLineItem").isNull(),
                1
            )
        ).alias("Missing_Key_Components")
    )
)

# COMMAND ----------

products = spark.table("adventureworks.bronze.products")

customers = spark.table("adventureworks.bronze.customers")

territories = spark.table("adventureworks.bronze.territories")

# COMMAND ----------

print("Products:", products.columns)

print("Customers:", customers.columns)

print("Territories:", territories.columns)

# COMMAND ----------

product_keys = products.select(
    F.expr("try_cast(ProductKey AS INT)").alias("ProductKey")
)

customer_keys = customers.select(
    F.expr("try_cast(CustomerKey AS INT)").alias("CustomerKey")
)

territory_keys = territories.select(
    F.expr("try_cast(SalesTerritoryKey AS INT)").alias("TerritoryKey")
)

# COMMAND ----------

orphan_products = sales_enriched.join(
    product_keys,
    on="ProductKey",
    how="left_anti"
)

print("Orphan product records:", orphan_products.count())

# COMMAND ----------

orphan_customers = sales_enriched.join(
    customer_keys,
    on="CustomerKey",
    how="left_anti"
)

print("Orphan customer records:", orphan_customers.count())

# COMMAND ----------

orphan_territories = sales_enriched.join(
    territory_keys,
    on="TerritoryKey",
    how="left_anti"
)

print("Orphan territory records:", orphan_territories.count())

# COMMAND ----------

integrity_results = [
    ("Products", orphan_products.count()),
    ("Customers", orphan_customers.count()),
    ("Territories", orphan_territories.count())
]

integrity_df = spark.createDataFrame(
    integrity_results,
    ["reference_table", "orphan_count"]
)

integrity_df = integrity_df.withColumn(
    "status",
    F.when(F.col("orphan_count") == 0, "PASS")
     .otherwise("FAIL")
)

display(integrity_df)

# COMMAND ----------

import uuid

silver_batch_id = str(uuid.uuid4())

sales_silver = (
    sales_enriched
    .withColumn(
        "_silver_processed_at",
        F.current_timestamp()
    )
    .withColumn(
        "_silver_batch_id",
        F.lit(silver_batch_id)
    )
)

display(sales_silver.limit(10))

# COMMAND ----------

sales_silver.printSchema()

# COMMAND ----------

assert sales_silver.count() == 56046, "Row count mismatch"

assert duplicate_keys.count() == 0, "Duplicate keys detected"

assert orphan_products.count() == 0, "Orphan products detected"

assert orphan_customers.count() == 0, "Orphan customers detected"

assert orphan_territories.count() == 0, "Orphan territories detected"

print("All pre-write checks passed")

# COMMAND ----------

(
    sales_silver.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("adventureworks.silver.sales")
)

# COMMAND ----------

sales_check = spark.table("adventureworks.silver.sales")

display(sales_check.limit(10))

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_records,
# MAGIC     COUNT(DISTINCT SalesOrderLineKey) AS unique_keys,
# MAGIC     SUM(OrderQuantity) AS total_units,
# MAGIC     MIN(OrderDate) AS first_order,
# MAGIC     MAX(OrderDate) AS last_order
# MAGIC FROM adventureworks.silver.sales;

# COMMAND ----------

# MAGIC %md
# MAGIC Customers Silver Transformation

# COMMAND ----------

customers_df = spark.table("adventureworks.bronze.customers")

display(customers_df.limit(10))

# COMMAND ----------

def profile_data(df):

    business_cols = [
        c for c in df.columns
        if not c.startswith("_")
    ]

    results = []

    for c in business_cols:

        stats = df.select(
            F.count(
                F.when(F.col(c).isNull(), 1)
            ).alias("null_count"),

            F.count(
                F.when(
                    F.trim(F.col(c).cast("string")) == "", 1
                )
            ).alias("empty_count"),

            F.countDistinct(c).alias("distinct_count")
        ).first()

        results.append((
            c,
            stats["null_count"],
            stats["empty_count"],
            stats["distinct_count"]
        ))

    return spark.createDataFrame(
        results,
        [
            "column_name",
            "null_count",
            "empty_count",
            "distinct_count"
        ]
    )

# COMMAND ----------

customer_profile = profile_data(customers_df)

display(customer_profile)

# COMMAND ----------

display(
    customers_df.select(
        F.count("*").alias("Total_Records"),
        F.countDistinct("CustomerKey").alias("Unique_Customers")
    )
)

# COMMAND ----------

categorical_columns = [
    "Prefix",
    "Gender",
    "MaritalStatus",
    "EducationLevel",
    "Occupation",
    "HomeOwner"
]

for c in categorical_columns:

    print(f"Distribution of {c}")

    display(
        customers_df
        .groupBy(c)
        .count()
        .orderBy(F.desc("count"))
    )

# COMMAND ----------

display(
    customers_df.select(
        "BirthDate",
        "AnnualIncome",
        "TotalChildren",
        "EmailAddress"
    ).limit(15)
)

# COMMAND ----------

display(
    customers_df
    .groupBy("AnnualIncome")
    .count()
    .orderBy("AnnualIncome")
)

# COMMAND ----------

display(
    customers_df
    .groupBy("Prefix", "Gender")
    .count()
    .orderBy(F.desc("count"))
)

# COMMAND ----------

customers_clean = (
    customers_df
    .fillna({
        "Prefix": "Unknown"
    })
)

# COMMAND ----------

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

# COMMAND ----------

display(
    customers_clean.select(
        "AnnualIncome",

        F.trim(
            F.col("AnnualIncome")
        ).alias("Trimmed_Income"),

        F.regexp_replace(
            F.trim(F.col("AnnualIncome")),
            r"[$,]",
            ""
        ).alias("Cleaned_Income")
    ).limit(10)
)

# COMMAND ----------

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

# COMMAND ----------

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

# COMMAND ----------

customers_transformed.printSchema()

display(customers_transformed.limit(10))

# COMMAND ----------

display(profile_data(customers_transformed))

# COMMAND ----------

display(
    customers_transformed.select(
        F.count("*").alias("Total_Customers"),

        F.countDistinct("CustomerKey").alias("Unique_Customers"),

        F.countDistinct("EmailAddress").alias("Unique_Emails"),

        F.min("AnnualIncome").alias("Min_Income"),

        F.max("AnnualIncome").alias("Max_Income"),

        F.min("BirthDate").alias("Earliest_BirthDate"),

        F.max("BirthDate").alias("Latest_BirthDate"),

        F.min("TotalChildren").alias("Min_Children"),

        F.max("TotalChildren").alias("Max_Children")
    )
)

# COMMAND ----------

for c in ["Prefix", "Gender", "MaritalStatus", "HomeOwner"]:

    display(
        customers_transformed
        .groupBy(c)
        .count()
        .orderBy(F.desc("count"))
    )

# COMMAND ----------

duplicate_names = (
    customers_transformed
    .groupBy("FullName")
    .count()
    .filter(F.col("count") > 1)
    .orderBy(F.desc("count"))
)

display(duplicate_names)

# COMMAND ----------

email_pattern = r"^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$"

invalid_emails = customers_transformed.filter(
    ~F.col("EmailAddress").rlike(email_pattern)
)

print("Invalid email count:", invalid_emails.count())

display(invalid_emails.limit(10))

# COMMAND ----------

customers_age = customers_transformed.withColumn(
    "AgeAtReferenceDate",
    F.floor(
        F.months_between(
            F.lit("2017-06-30").cast("date"),
            F.col("BirthDate")
        ) / 12
    ).cast("int")
)

# COMMAND ----------

bronze_encoding_issues = customers_df.filter(
    F.col("FirstName").contains("�") |
    F.col("LastName").contains("�") |
    F.col("EmailAddress").contains("�")
)

print("Bronze encoding issues:", bronze_encoding_issues.count())

# COMMAND ----------

customer_path = (
    "abfss://transform@<your-storage-account>.dfs.core.windows.net/"
    "AdventureWorks_Customers.csv"
)

customers_test = (
    spark.read
    .format("csv")
    .option("header", "true")
    .option("inferSchema", "false")
    .option("encoding", "windows-1252")
    .load(customer_path)
)

# COMMAND ----------

display(
    customers_test.filter(
        F.col("CustomerKey").isin(
            "11096", "11253", "12527", "12991", "13225"
        )
    ).select(
        "CustomerKey",
        "FirstName",
        "LastName",
        "EmailAddress"
    )
)

# COMMAND ----------

print("Total records:", customers_test.count())

print(
    "Replacement character count:",
    customers_test.filter(
        F.col("FirstName").contains("�") |
        F.col("LastName").contains("�") |
        F.col("EmailAddress").contains("�")
    ).count()
)

# COMMAND ----------

display(
    customers_test.select(
        F.count("*").alias("Total_Records"),
        F.countDistinct("CustomerKey").alias("Unique_Keys")
    )
)

# COMMAND ----------

repair_customers = customers_test.join(
    bronze_encoding_issues.select("CustomerKey"),
    on="CustomerKey",
    how="inner"
)

print("Records to repair:", repair_customers.count())

# COMMAND ----------

repair_customers.createOrReplaceTempView(
    "customer_encoding_repair"
)

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO adventureworks.bronze.customers AS target
# MAGIC USING customer_encoding_repair AS source
# MAGIC
# MAGIC ON target.CustomerKey = source.CustomerKey
# MAGIC
# MAGIC WHEN MATCHED THEN
# MAGIC UPDATE SET
# MAGIC     target.FirstName = source.FirstName,
# MAGIC     target.LastName = source.LastName,
# MAGIC     target.EmailAddress = source.EmailAddress;

# COMMAND ----------

customers_df = spark.table(
    "adventureworks.bronze.customers"
)

remaining_issues = customers_df.filter(
    F.col("FirstName").contains("�") |
    F.col("LastName").contains("�") |
    F.col("EmailAddress").contains("�")
)

print("Total customers:", customers_df.count())
print("Remaining issues:", remaining_issues.count())

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY adventureworks.bronze.customers;

# COMMAND ----------

email_pattern = r"^[\p{L}\p{N}._%+-]+@[\p{L}\p{N}.-]+\.[\p{L}]{2,}$"

invalid_emails = customers_transformed.filter(
    ~F.col("EmailAddress").rlike(email_pattern)
)

print("Invalid emails:", invalid_emails.count())

display(invalid_emails.limit(10))

# COMMAND ----------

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

# COMMAND ----------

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

display(
    customers_validated
    .groupBy("DataQualityStatus")
    .count()
)

# COMMAND ----------

import uuid

customer_silver_batch_id = str(uuid.uuid4())

customers_silver = (
    customers_validated
    .withColumn(
        "_silver_processed_at",
        F.current_timestamp()
    )
    .withColumn(
        "_silver_batch_id",
        F.lit(customer_silver_batch_id)
    )
)

# COMMAND ----------

import uuid

customer_silver_batch_id = str(uuid.uuid4())

customers_silver = (
    customers_validated
    .withColumn(
        "_silver_processed_at",
        F.current_timestamp()
    )
    .withColumn(
        "_silver_batch_id",
        F.lit(customer_silver_batch_id)
    )
)

# COMMAND ----------

(
    customers_silver.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("adventureworks.silver.customers")
)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS Total_Customers,
# MAGIC     COUNT(DISTINCT CustomerKey) AS Unique_Customers,
# MAGIC     MIN(AnnualIncome) AS Minimum_Income,
# MAGIC     MAX(AnnualIncome) AS Maximum_Income,
# MAGIC     ROUND(AVG(AnnualIncome), 2) AS Average_Income,
# MAGIC     SUM(CASE WHEN HomeOwner THEN 1 ELSE 0 END) AS Home_Owners,
# MAGIC     SUM(CASE WHEN Gender = 'Unknown' THEN 1 ELSE 0 END) AS Unknown_Gender
# MAGIC FROM adventureworks.silver.customers;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS Orphan_Customers
# MAGIC FROM adventureworks.silver.sales s
# MAGIC LEFT ANTI JOIN adventureworks.silver.customers c
# MAGIC ON s.CustomerKey = c.CustomerKey;

# COMMAND ----------

products_df = spark.table("adventureworks.bronze.products")

display(products_df.limit(10))

# COMMAND ----------

product_profile = profile_data(products_df)

display(product_profile)

# COMMAND ----------

display(
    products_df.select(
        F.count("*").alias("Total_Products"),
        F.countDistinct("ProductKey").alias("Unique_ProductKeys"),
        F.countDistinct("ProductSKU").alias("Unique_SKUs"),
        F.countDistinct("ProductName").alias("Unique_ProductNames"),
        F.countDistinct("ModelName").alias("Unique_Models")
    )
)

# COMMAND ----------

product_categories = [
    "ProductColor",
    "ProductSize",
    "ProductStyle"
]

for c in product_categories:

    print(f"Distribution of {c}")

    display(
        products_df
        .groupBy(c)
        .count()
        .orderBy(F.desc("count"))
    )

# COMMAND ----------

display(
    products_df.select(
        "ProductKey",
        "ProductName",
        "ProductCost",
        "ProductPrice"
    ).limit(20)
)

# COMMAND ----------

product_encoding_check = products_df.filter(
    F.col("ProductName").contains("�") |
    F.col("ProductDescription").contains("�") |
    F.col("ModelName").contains("�")
)

print("Encoding issues:", product_encoding_check.count())

display(product_encoding_check.limit(10))

# COMMAND ----------

subcategories_df = spark.table(
    "adventureworks.bronze.product_subcategories"
)

categories_df = spark.table(
    "adventureworks.bronze.product_categories"
)

display(subcategories_df.limit(10))
display(categories_df)

# COMMAND ----------

display(
    products_df
    .groupBy("ProductSize", "ProductStyle")
    .count()
    .orderBy(F.desc("count"))
)

# COMMAND ----------

print(
    "Both size and style are zero:",
    products_df.filter(
        (F.col("ProductSize") == "0") &
        (F.col("ProductStyle") == "0")
    ).count()
)

# COMMAND ----------

display(
    products_df.filter(
        (F.col("ProductColor") == "NA") |
        (F.col("ProductSize") == "0") |
        (F.col("ProductStyle") == "0")
    ).select(
        "ProductName",
        "ProductColor",
        "ProductSize",
        "ProductStyle"
    ).limit(25)
)

# COMMAND ----------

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

# COMMAND ----------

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

products_typed.printSchema()

# COMMAND ----------

display(profile_data(products_typed))

# COMMAND ----------

display(
    products_typed.select(

        F.count("*").alias("Total_Products"),

        F.count(
            F.when(F.col("ProductCost") < 0, 1)
        ).alias("Negative_Cost"),

        F.count(
            F.when(F.col("ProductPrice") < 0, 1)
        ).alias("Negative_Price"),

        F.count(
            F.when(F.col("ProductCost") == 0, 1)
        ).alias("Zero_Cost"),

        F.count(
            F.when(F.col("ProductPrice") == 0, 1)
        ).alias("Zero_Price"),

        F.count(
            F.when(
                F.col("ProductPrice") < F.col("ProductCost"), 1
            )
        ).alias("Below_Cost"),

        F.count(
            F.when(
                F.col("ProductPrice") == F.col("ProductCost"), 1
            )
        ).alias("At_Cost")
    )
)

# COMMAND ----------

display(
    products_typed.select(

        F.min("ProductCost").alias("Min_Cost"),

        F.max("ProductCost").alias("Max_Cost"),

        F.round(
            F.avg("ProductCost"), 4
        ).alias("Average_Cost"),

        F.min("ProductPrice").alias("Min_Price"),

        F.max("ProductPrice").alias("Max_Price"),

        F.round(
            F.avg("ProductPrice"), 4
        ).alias("Average_Price")
    )
)

# COMMAND ----------

subcategory_keys = subcategories_df.select(
    F.expr(
        "try_cast(ProductSubcategoryKey AS INT)"
    ).alias("ProductSubcategoryKey")
)

orphan_products_subcategory = products_typed.join(
    subcategory_keys,
    on="ProductSubcategoryKey",
    how="left_anti"
)

print(
    "Products without valid subcategory:",
    orphan_products_subcategory.count()
)

# COMMAND ----------

category_keys = categories_df.select(
    F.expr(
        "try_cast(ProductCategoryKey AS INT)"
    ).alias("ProductCategoryKey")
)

orphan_subcategories = (
    subcategories_df
    .withColumn(
        "ProductCategoryKey",
        F.expr("try_cast(ProductCategoryKey AS INT)")
    )
    .join(
        category_keys,
        on="ProductCategoryKey",
        how="left_anti"
    )
)

print(
    "Subcategories without valid category:",
    orphan_subcategories.count()
)

# COMMAND ----------

import uuid

product_silver_batch_id = str(uuid.uuid4())

products_silver = (
    products_typed
    .withColumn(
        "_silver_processed_at",
        F.current_timestamp()
    )
    .withColumn(
        "_silver_batch_id",
        F.lit(product_silver_batch_id)
    )
)

# COMMAND ----------

product_count = products_silver.count()

assert product_count == products_df.count(), "Row count mismatch"

assert (
    products_silver.select("ProductKey").distinct().count()
    == product_count
), "Duplicate product keys"

assert products_silver.filter(
    F.col("ProductKey").isNull() |
    F.col("ProductSubcategoryKey").isNull() |
    F.col("ProductCost").isNull() |
    F.col("ProductPrice").isNull()
).count() == 0, "Datatype conversion failures"

assert orphan_products_subcategory.count() == 0, "Orphan products"

assert product_encoding_check.count() == 0, "Encoding issues"

(
    products_silver.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("adventureworks.silver.products")
)

print("Products Silver table saved successfully")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS Total_Products,
# MAGIC     COUNT(DISTINCT ProductKey) AS Unique_Products,
# MAGIC     COUNT(DISTINCT ProductSKU) AS Unique_SKUs,
# MAGIC     MIN(ProductCost) AS Minimum_Cost,
# MAGIC     MAX(ProductCost) AS Maximum_Cost,
# MAGIC     MIN(ProductPrice) AS Minimum_Price,
# MAGIC     MAX(ProductPrice) AS Maximum_Price
# MAGIC FROM adventureworks.silver.products;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS Total_Products,
# MAGIC     COUNT(DISTINCT ProductKey) AS Unique_Products,
# MAGIC     COUNT(DISTINCT ProductSKU) AS Unique_SKUs,
# MAGIC     MIN(ProductCost) AS Minimum_Cost,
# MAGIC     MAX(ProductCost) AS Maximum_Cost,
# MAGIC     MIN(ProductPrice) AS Minimum_Price,
# MAGIC     MAX(ProductPrice) AS Maximum_Price
# MAGIC FROM adventureworks.silver.products;

# COMMAND ----------

display(profile_data(categories_df))

display(profile_data(subcategories_df))

# COMMAND ----------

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

# COMMAND ----------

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

def add_silver_metadata(df, batch_id):

    return (
        df
        .withColumn(
            "_silver_processed_at",
            F.current_timestamp()
        )
        .withColumn(
            "_silver_batch_id",
            F.lit(batch_id)
        )
    )

# COMMAND ----------

hierarchy_batch_id = str(uuid.uuid4())

categories_silver = add_silver_metadata(
    categories_silver,
    hierarchy_batch_id
)

subcategories_silver = add_silver_metadata(
    subcategories_silver,
    hierarchy_batch_id
)

# COMMAND ----------

def save_silver_table(df, table_name, primary_key, source_count):

    target_table = f"adventureworks.silver.{table_name}"

    stats = df.select(
        F.count("*").alias("total"),
        F.countDistinct(primary_key).alias("unique_keys"),
        F.count(
            F.when(F.col(primary_key).isNull(), 1)
        ).alias("null_keys")
    ).first()

    if stats["total"] != source_count:
        raise ValueError(f"Row count mismatch: {table_name}")

    if stats["null_keys"] > 0:
        raise ValueError(f"Null primary keys: {table_name}")

    if stats["total"] != stats["unique_keys"]:
        raise ValueError(f"Duplicate primary keys: {table_name}")

    (
        df.write
        .format("delta")
        .mode("overwrite")
        .saveAsTable(target_table)
    )

    print(f"Successfully saved: {target_table}")
    print(f"Records loaded: {stats['total']}")

# COMMAND ----------

orphan_subcategories_check = subcategories_silver.join(
    categories_silver.select("ProductCategoryKey"),
    on="ProductCategoryKey",
    how="left_anti"
)

assert orphan_subcategories_check.count() == 0, "Orphan subcategories"

assert categories_silver.filter(
    F.col("CategoryName").isNull() |
    (F.col("CategoryName") == "")
).count() == 0, "Missing category names"

assert subcategories_silver.filter(
    F.col("SubcategoryName").isNull() |
    (F.col("SubcategoryName") == "")
).count() == 0, "Missing subcategory names"

print("Hierarchy validation passed")

# COMMAND ----------

save_silver_table(
    categories_silver,
    "product_categories",
    "ProductCategoryKey",
    categories_df.count()
)

save_silver_table(
    subcategories_silver,
    "product_subcategories",
    "ProductSubcategoryKey",
    subcategories_df.count()
)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     c.CategoryName,
# MAGIC     COUNT(DISTINCT s.ProductSubcategoryKey) AS Total_Subcategories,
# MAGIC     COUNT(DISTINCT p.ProductKey) AS Total_Products
# MAGIC FROM adventureworks.silver.product_categories c
# MAGIC
# MAGIC LEFT JOIN adventureworks.silver.product_subcategories s
# MAGIC     ON c.ProductCategoryKey = s.ProductCategoryKey
# MAGIC
# MAGIC LEFT JOIN adventureworks.silver.products p
# MAGIC     ON s.ProductSubcategoryKey = p.ProductSubcategoryKey
# MAGIC
# MAGIC GROUP BY c.CategoryName
# MAGIC ORDER BY Total_Products DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN adventureworks.silver;

# COMMAND ----------

returns_df = spark.table("adventureworks.bronze.returns")

display(returns_df.limit(15))

# COMMAND ----------

returns_df.printSchema()

print("Total records:", returns_df.count())
print("Total columns:", len(returns_df.columns))

# COMMAND ----------

returns_profile = profile_data(returns_df)

display(returns_profile)

# COMMAND ----------

display(
    returns_df
    .groupBy("ReturnQuantity")
    .count()
    .orderBy("ReturnQuantity")
)

# COMMAND ----------

return_business_columns = [
    c for c in returns_df.columns
    if not c.startswith("_")
]

total_returns = returns_df.count()

distinct_returns = (
    returns_df
    .select(return_business_columns)
    .distinct()
    .count()
)

print("Total records:", total_returns)
print("Distinct records:", distinct_returns)
print("Additional duplicate occurrences:",
      total_returns - distinct_returns)

# COMMAND ----------

return_duplicates = (
    returns_df
    .groupBy(*return_business_columns)
    .count()
    .filter(F.col("count") > 1)
    .orderBy(F.desc("count"))
)

display(return_duplicates)

# COMMAND ----------

return_key_check = (
    returns_df
    .groupBy(
        "ReturnDate",
        "ProductKey",
        "TerritoryKey"
    )
    .count()
    .filter(F.col("count") > 1)
)

print("Repeated key combinations:", return_key_check.count())

display(return_key_check.limit(10))

# COMMAND ----------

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

returns_typed.printSchema()

display(returns_typed.limit(10))

# COMMAND ----------

display(profile_data(returns_typed))

# COMMAND ----------

display(
    returns_typed.select(

        F.count("*").alias("Total_Records"),

        F.sum("ReturnQuantity").alias("Total_Units_Returned"),

        F.min("ReturnQuantity").alias("Min_Quantity"),

        F.max("ReturnQuantity").alias("Max_Quantity"),

        F.count(
            F.when(F.col("ReturnQuantity") <= 0, 1)
        ).alias("Invalid_Quantity"),

        F.count(
            F.when(F.col("ProductKey") <= 0, 1)
        ).alias("Invalid_ProductKey"),

        F.count(
            F.when(F.col("TerritoryKey") <= 0, 1)
        ).alias("Invalid_TerritoryKey"),

        F.count(
            F.when(F.col("ReturnDate") > F.current_date(), 1)
        ).alias("Future_Dates")
    )
)

# COMMAND ----------

display(
    returns_typed.select(
        F.min("ReturnDate").alias("First_Return_Date"),
        F.max("ReturnDate").alias("Last_Return_Date")
    )
)

# COMMAND ----------

product_keys = (
    spark.table("adventureworks.silver.products")
    .select("ProductKey")
)

orphan_return_products = returns_typed.join(
    product_keys,
    on="ProductKey",
    how="left_anti"
)

print(
    "Returns with invalid products:",
    orphan_return_products.count()
)

# COMMAND ----------

territory_keys = (
    spark.table("adventureworks.bronze.territories")
    .select(
        F.expr(
            "try_cast(SalesTerritoryKey AS INT)"
        ).alias("TerritoryKey")
    )
)

orphan_return_territories = returns_typed.join(
    territory_keys,
    on="TerritoryKey",
    how="left_anti"
)

print(
    "Returns with invalid territories:",
    orphan_return_territories.count()
)

# COMMAND ----------

return_key_check = (
    returns_typed
    .groupBy(
        "ReturnDate",
        "ProductKey",
        "TerritoryKey"
    )
    .agg(
        F.count("*").alias("RecordCount"),
        F.sum("ReturnQuantity").alias("TotalReturned")
    )
    .filter(F.col("RecordCount") > 1)
)

print("Repeated combinations:", return_key_check.count())

display(return_key_check.limit(10))

# COMMAND ----------

returns_batch_id = str(uuid.uuid4())

returns_silver = add_silver_metadata(
    returns_typed,
    returns_batch_id
)

# COMMAND ----------

invalid_returns = returns_silver.filter(
    F.col("ReturnDate").isNull() |
    F.col("ProductKey").isNull() |
    F.col("TerritoryKey").isNull() |
    F.col("ReturnQuantity").isNull() |
    (F.col("ReturnQuantity") <= 0) |
    (F.col("ProductKey") <= 0) |
    (F.col("TerritoryKey") <= 0) |
    (F.col("ReturnDate") > F.current_date())
)

if returns_silver.count() != returns_df.count():
    raise ValueError("Row count mismatch")

if invalid_returns.count() > 0:
    raise ValueError("Invalid return records detected")

if orphan_return_products.count() > 0:
    raise ValueError("Orphan products detected")

if orphan_return_territories.count() > 0:
    raise ValueError("Orphan territories detected")

(
    returns_silver.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("adventureworks.silver.returns")
)

print("Returns Silver table saved successfully")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS Total_Return_Records,
# MAGIC     SUM(ReturnQuantity) AS Total_Units_Returned,
# MAGIC     COUNT(DISTINCT ProductKey) AS Products_Returned,
# MAGIC     COUNT(DISTINCT TerritoryKey) AS Territories,
# MAGIC     MIN(ReturnDate) AS First_Return_Date,
# MAGIC     MAX(ReturnDate) AS Last_Return_Date
# MAGIC FROM adventureworks.silver.returns;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     'Bronze' AS Layer,
# MAGIC     COUNT(*) AS Total_Records,
# MAGIC     SUM(TRY_CAST(ReturnQuantity AS INT)) AS Total_Quantity
# MAGIC FROM adventureworks.bronze.returns
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'Silver' AS Layer,
# MAGIC     COUNT(*) AS Total_Records,
# MAGIC     SUM(ReturnQuantity) AS Total_Quantity
# MAGIC FROM adventureworks.silver.returns;

# COMMAND ----------

territories_df = spark.table(
    "adventureworks.bronze.territories"
)

display(territories_df)

territories_df.printSchema()

# COMMAND ----------

display(profile_data(territories_df))

# COMMAND ----------

display(
    territories_df
    .groupBy("Continent", "Country")
    .count()
    .orderBy("Continent", "Country")
)

# COMMAND ----------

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

display(territories_clean)

# COMMAND ----------

display(profile_data(territories_clean))

# COMMAND ----------

display(
    territories_clean.select(
        F.count("*").alias("Total_Territories"),
        F.countDistinct("TerritoryKey").alias("Unique_Keys"),
        F.countDistinct("Region").alias("Total_Regions"),
        F.countDistinct("Country").alias("Total_Countries"),
        F.countDistinct("Continent").alias("Total_Continents")
    )
)

# COMMAND ----------

invalid_territories = territories_clean.filter(
    F.col("Region").isNull() |
    F.col("Country").isNull() |
    F.col("Continent").isNull() |
    (F.col("Region") == "") |
    (F.col("Country") == "") |
    (F.col("Continent") == "")
)

print("Invalid territories:", invalid_territories.count())

display(invalid_territories)

# COMMAND ----------

territories_silver = add_silver_metadata(
    territories_clean,
    str(uuid.uuid4())
)

if invalid_territories.count() > 0:
    raise ValueError("Invalid geographic attributes detected")

save_silver_table(
    territories_silver,
    "territories",
    "TerritoryKey",
    territories_df.count()
)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     'Sales' AS Source_Table,
# MAGIC     COUNT(*) AS Orphan_Records
# MAGIC FROM adventureworks.silver.sales s
# MAGIC
# MAGIC LEFT ANTI JOIN adventureworks.silver.territories t
# MAGIC ON s.TerritoryKey = t.TerritoryKey
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'Returns' AS Source_Table,
# MAGIC     COUNT(*) AS Orphan_Records
# MAGIC FROM adventureworks.silver.returns r
# MAGIC
# MAGIC LEFT ANTI JOIN adventureworks.silver.territories t
# MAGIC ON r.TerritoryKey = t.TerritoryKey;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     t.Continent,
# MAGIC     t.Country,
# MAGIC     SUM(s.OrderQuantity) AS Total_Units_Sold
# MAGIC FROM adventureworks.silver.sales s
# MAGIC
# MAGIC INNER JOIN adventureworks.silver.territories t
# MAGIC ON s.TerritoryKey = t.TerritoryKey
# MAGIC
# MAGIC GROUP BY
# MAGIC     t.Continent,
# MAGIC     t.Country
# MAGIC
# MAGIC ORDER BY Total_Units_Sold DESC;

# COMMAND ----------

calendar_df = spark.table(
    "adventureworks.bronze.calendar"
)

display(calendar_df.limit(10))

calendar_df.printSchema()

print("Total records:", calendar_df.count())

# COMMAND ----------

display(profile_data(calendar_df))

# COMMAND ----------

calendar_clean = (
    calendar_df
    .withColumn(
        "Date",
        F.expr(
            "try_to_timestamp(`Date`, 'M/d/yyyy')"
        ).cast("date")
    )
)

display(calendar_clean.limit(10))

# COMMAND ----------

display(
    calendar_clean.select(

        F.count("*").alias("Total_Records"),

        F.countDistinct("Date").alias("Unique_Dates"),

        F.min("Date").alias("Start_Date"),

        F.max("Date").alias("End_Date"),

        F.count(
            F.when(F.col("Date").isNull(), 1)
        ).alias("Null_Dates")
    )
)

# COMMAND ----------

date_stats = calendar_clean.select(
    F.min("Date").alias("start_date"),
    F.max("Date").alias("end_date"),
    F.countDistinct("Date").alias("actual_days")
).first()

expected_days = (
    date_stats["end_date"] -
    date_stats["start_date"]
).days + 1

print("Expected days:", expected_days)
print("Actual unique days:", date_stats["actual_days"])
print("Missing days:", expected_days - date_stats["actual_days"])

# COMMAND ----------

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

display(calendar_enriched.limit(10))

# COMMAND ----------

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

display(calendar_final.limit(10))

# COMMAND ----------

sales_dates = (
    spark.table("adventureworks.silver.sales")
    .select(
        F.col("OrderDate").alias("Date")
    )
    .distinct()
)

missing_sales_dates = sales_dates.join(
    calendar_final.select("Date"),
    on="Date",
    how="left_anti"
)

print("Missing sales dates:", missing_sales_dates.count())

display(missing_sales_dates)

# COMMAND ----------

return_dates = (
    spark.table("adventureworks.silver.returns")
    .select(
        F.col("ReturnDate").alias("Date")
    )
    .distinct()
)

missing_return_dates = return_dates.join(
    calendar_final.select("Date"),
    on="Date",
    how="left_anti"
)

print("Missing return dates:", missing_return_dates.count())

display(missing_return_dates)

# COMMAND ----------

calendar_silver = add_silver_metadata(
    calendar_final,
    str(uuid.uuid4())
)

# COMMAND ----------

if missing_sales_dates.count() > 0:
    raise ValueError("Missing sales dates")

if missing_return_dates.count() > 0:
    raise ValueError("Missing return dates")

if expected_days != date_stats["actual_days"]:
    raise ValueError("Calendar continuity failed")

save_silver_table(
    calendar_silver,
    "calendar",
    "DateKey",
    calendar_df.count()
)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS Total_Days,
# MAGIC     COUNT(DISTINCT DateKey) AS Unique_DateKeys,
# MAGIC     MIN(`Date`) AS Start_Date,
# MAGIC     MAX(`Date`) AS End_Date,
# MAGIC     COUNT(DISTINCT Year) AS Total_Years,
# MAGIC     COUNT(DISTINCT YearMonth) AS Total_Months,
# MAGIC     SUM(CASE WHEN IsWeekend THEN 1 ELSE 0 END) AS Weekend_Days,
# MAGIC     SUM(CASE WHEN IsWeekday THEN 1 ELSE 0 END) AS Weekdays
# MAGIC FROM adventureworks.silver.calendar;

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN adventureworks.silver;

# COMMAND ----------

silver_tables = {
    "sales": [
        "sales_2015",
        "sales_2016",
        "sales_2017"
    ],
    "customers": ["customers"],
    "products": ["products"],
    "product_categories": ["product_categories"],
    "product_subcategories": ["product_subcategories"],
    "returns": ["returns"],
    "territories": ["territories"],
    "calendar": ["calendar"]
}

# COMMAND ----------

import builtins

silver_results = []

for silver_table, bronze_tables in silver_tables.items():

    bronze_count = builtins.sum(
        spark.table(
            f"adventureworks.bronze.{table}"
        ).count()
        for table in bronze_tables
    )

    silver_count = spark.table(
        f"adventureworks.silver.{silver_table}"
    ).count()

    difference = bronze_count - silver_count

    status = "PASS" if difference == 0 else "FAIL"

    silver_results.append((
        silver_table,
        bronze_count,
        silver_count,
        difference,
        status
    ))

silver_validation_df = spark.createDataFrame(
    silver_results,
    [
        "Table_Name",
        "Bronze_Count",
        "Silver_Count",
        "Difference",
        "Status"
    ]
)

display(silver_validation_df)

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS adventureworks.audit.silver_validation_log
# MAGIC (
# MAGIC     validation_run_id STRING,
# MAGIC     table_name STRING,
# MAGIC     bronze_count BIGINT,
# MAGIC     silver_count BIGINT,
# MAGIC     difference BIGINT,
# MAGIC     status STRING,
# MAGIC     validation_timestamp TIMESTAMP
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

import uuid

silver_validation_run_id = str(uuid.uuid4())

silver_audit_df = (
    silver_validation_df

    .withColumn(
        "validation_run_id",
        F.lit(silver_validation_run_id)
    )

    .withColumn(
        "validation_timestamp",
        F.current_timestamp()
    )

    .select(
        "validation_run_id",
        F.col("Table_Name").alias("table_name"),
        F.col("Bronze_Count").alias("bronze_count"),
        F.col("Silver_Count").alias("silver_count"),
        F.col("Difference").alias("difference"),
        F.col("Status").alias("status"),
        "validation_timestamp"
    )
)

display(silver_audit_df)

# COMMAND ----------

silver_audit_df.createOrReplaceTempView(
    "silver_audit_temp"
)

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO adventureworks.audit.silver_validation_log AS target
# MAGIC
# MAGIC USING silver_audit_temp AS source
# MAGIC
# MAGIC ON target.validation_run_id = source.validation_run_id
# MAGIC AND target.table_name = source.table_name
# MAGIC
# MAGIC WHEN NOT MATCHED THEN
# MAGIC INSERT *;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     validation_run_id,
# MAGIC     COUNT(*) AS Total_Tables,
# MAGIC     SUM(bronze_count) AS Bronze_Records,
# MAGIC     SUM(silver_count) AS Silver_Records,
# MAGIC     SUM(ABS(difference)) AS Total_Difference,
# MAGIC     COUNT_IF(status = 'PASS') AS Passed_Tables,
# MAGIC     COUNT_IF(status = 'FAIL') AS Failed_Tables,
# MAGIC     MAX(validation_timestamp) AS Validation_Time
# MAGIC FROM adventureworks.audit.silver_validation_log
# MAGIC GROUP BY validation_run_id
# MAGIC ORDER BY Validation_Time DESC;

# COMMAND ----------

failed_tables = silver_validation_df.filter(
    F.col("Status") == "FAIL"
)

if silver_validation_df.count() != 8:
    raise ValueError("Incomplete Silver validation")

if failed_tables.count() > 0:

    display(failed_tables)

    raise ValueError(
        "Silver reconciliation failed. Stop Gold processing."
    )

print("All 8 Silver tables passed reconciliation")
print("Ready for Gold processing")