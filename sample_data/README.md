# Sample Data & Excluded Raw Datasets

Raw CSV datasets and full Parquet table backups are intentionally excluded from this public repository to keep the repository lightweight and prevent exposure of customer-level records (names, birth dates, email addresses, and income values).

## Original Source Files (10 CSVs)

When running the pipeline in your own Azure environment, upload the standard public AdventureWorks CSV dataset files to your ADLS Gen2 container root:

| Source CSV File | Bronze Target Table | Encoding | Verified Row Count |
|---|---|---|---|
| `AdventureWorks_Calendar.csv` | `adventureworks.bronze.calendar` | UTF-8 | 912 |
| `AdventureWorks_Customers.csv` | `adventureworks.bronze.customers` | Windows-1252 | 18,148 |
| `AdventureWorks_Product_Categories.csv` | `adventureworks.bronze.product_categories` | UTF-8 | 4 |
| `AdventureWorks_Product_Subcategories.csv` | `adventureworks.bronze.product_subcategories` | UTF-8 | 37 |
| `AdventureWorks_Products.csv` | `adventureworks.bronze.products` | UTF-8 | 293 |
| `AdventureWorks_Returns.csv` | `adventureworks.bronze.returns` | UTF-8 | 1,809 |
| `AdventureWorks_Sales_2015.csv` | `adventureworks.bronze.sales_2015` | UTF-8 | 2,630 |
| `AdventureWorks_Sales_2016.csv` | `adventureworks.bronze.sales_2016` | UTF-8 | 23,935 |
| `AdventureWorks_Sales_2017.csv` | `adventureworks.bronze.sales_2017` | UTF-8 | 29,481 |
| `AdventureWorks_Territories.csv` | `adventureworks.bronze.territories` | UTF-8 | 10 |

> **Encoding Warning:** Do not open and resave `AdventureWorks_Customers.csv` in Excel before uploading to ADLS Gen2. Keep the original Windows-1252 encoding intact so the Bronze ingestion reader (`encodings = {"AdventureWorks_Customers.csv": "windows-1252"}`) decodes extended Latin characters accurately.
