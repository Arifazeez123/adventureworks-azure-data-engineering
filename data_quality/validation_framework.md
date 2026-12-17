# Data Quality & Validation Framework

Data quality gates are embedded across every layer of the AdventureWorks pipeline rather than checked only at the end.

## Layer-by-Layer Validation Gates

### 1. Bronze Ingestion Gates (`01_Bronze_Refresh.py`)
- **`FAILFAST` CSV Parsing**: Rejects malformed CSV rows at read time instead of silently coercing or dropping records.
- **Unicode Replacement Character Scan (`\ufffd`)**: Scans every column in all 10 source files and raises a `ValueError` if any replacement character appears (preventing silent encoding corruption like the initial UTF-8 read of `AdventureWorks_Customers.csv`).
- **Non-Empty Source Check**: Rejects zero-row source files (`not stats.n`).
- **Schema Consistency Check**: Verifies `set(old.columns) == set(cols + metadata)` before overwriting existing Bronze Delta tables.
- **Post-Write Count Verification**: Confirms `spark.table(target).count() == source_count`.

### 2. Silver Pre-Write Gates (`02_Silver_Refresh.py`)
All 8 Silver tables must pass `preflight()` **before** any Silver Delta table is overwritten:

| Table | Primary Key Checked | Business & Structural Rules Enforced |
|---|---|---|
| `product_categories` | `ProductCategoryKey` | `trim(CategoryName) <> ''` |
| `product_subcategories` | `ProductSubcategoryKey` | `trim(SubcategoryName) <> ''` |
| `products` | `ProductKey` + unique `ProductSKU` | `ProductCost >= 0 AND ProductPrice >= 0 AND ProductSKU <> ''` |
| `customers` | `CustomerKey` | `DataQualityStatus = 'PASS' AND HomeOwner IS NOT NULL` (validates Unicode email regex, `AnnualIncome >= 0`, `BirthDate <= current_date()`, `TotalChildren >= 0`) |
| `territories` | `TerritoryKey` | `Region <> '' AND Country <> '' AND Continent <> ''` |
| `calendar` | `DateKey` | `` `Date` IS NOT NULL `` + continuous date span check (`datediff(max, min) + 1 == count`) |
| `sales` | `SalesOrderLineKey` | `OrderNumber <> '' AND OrderLineItem IS NOT NULL AND OrderQuantity > 0 AND StockDate <= OrderDate` |
| `returns` | *(None — duplicates preserved)* | `ReturnDate <= current_date() AND ReturnQuantity > 0 AND ProductKey > 0 AND TerritoryKey > 0` |

Additionally, `preflight()` verifies **9 referential integrity links** using `left_anti` joins:
1. `products.ProductSubcategoryKey -> product_subcategories.ProductSubcategoryKey`
2. `product_subcategories.ProductCategoryKey -> product_categories.ProductCategoryKey`
3. `sales.CustomerKey -> customers.CustomerKey`
4. `sales.OrderDate -> calendar.Date`
5. `returns.ReturnDate -> calendar.Date`
6. `sales.ProductKey -> products.ProductKey`
7. `sales.TerritoryKey -> territories.TerritoryKey`
8. `returns.ProductKey -> products.ProductKey`
9. `returns.TerritoryKey -> territories.TerritoryKey`

### 3. Gold Pre-Write & Post-Write Gates (`03_Gold_Dimensions.py`, `04_Gold_Facts.py`, `05_Gold_Validation.py`)
- **Dimension Pre-Checks (`03_Gold_Dimensions.py`)**: Verifies 1:1 source-to-dimension counts, key uniqueness, non-null product hierarchy (`CategoryName`, `SubcategoryName`, `ProductPrice`, `ProductCost`), `DataQualityStatus = 'PASS'`, and existing SCD Type 2 interval integrity (`invalid_history`). Stops on missing customers in incoming snapshots.
- **Fact Pre-Checks (`04_Gold_Facts.py`)**: Verifies non-null lookups, `qty > 0`, exact row and unit-sum parity with Silver, valid territories, unique `SalesOrderLineKey`, and `amount - cost == profit`.
- **Automated Gold Validation Suite (`05_Gold_Validation.py`)**: Runs **23 checks** across 6 categories against persisted Silver and Gold Delta tables, logs all results to `adventureworks.audit.gold_validation_log` (in `apply` mode), and raises `ValueError` if any check fails.
