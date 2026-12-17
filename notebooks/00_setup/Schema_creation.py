# Databricks notebook source
display(spark.sql("SHOW CATALOGS"))

# COMMAND ----------

spark.sql("USE CATALOG adventureworks")

# COMMAND ----------

spark.sql("CREATE SCHEMA IF NOT EXISTS bronze")
spark.sql("CREATE SCHEMA IF NOT EXISTS silver")
spark.sql("CREATE SCHEMA IF NOT EXISTS gold")

# COMMAND ----------

spark.sql("USE SCHEMA bronze")

# COMMAND ----------

display(spark.sql("""
    SELECT
        current_catalog() AS catalog,
        current_schema() AS schema
"""))