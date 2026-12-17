# Validation Results & Reconciliation Evidence

All reconciliation counts and automated validation totals below were verified from the completed automated Databricks `apply` run (`8m 54s`), Delta table audit logs, and the Power BI semantic model metrics.

## 1. Bronze-to-Silver Reconciliation (8/8 Passed)

| Silver Table | Bronze Source Table(s) | Bronze Count | Silver Count | Difference | Status |
|---|---|---:|---:|---:|---|
| `sales` | `sales_2015` (2,630) + `sales_2016` (23,935) + `sales_2017` (29,481) | 56,046 | 56,046 | 0 | PASS |
| `customers` | `customers` | 18,148 | 18,148 | 0 | PASS |
| `products` | `products` | 293 | 293 | 0 | PASS |
| `product_categories` | `product_categories` | 4 | 4 | 0 | PASS |
| `product_subcategories` | `product_subcategories` | 37 | 37 | 0 | PASS |
| `returns` | `returns` | 1,809 | 1,809 | 0 | PASS |
| `territories` | `territories` | 10 | 10 | 0 | PASS |
| `calendar` | `calendar` | 912 | 912 | 0 | PASS |

> **Inventory Note:** Across all 8 tables (different grains), total reconciled records = **77,259**.

## 2. Final Automated Gold Validation (`05_Gold_Validation.py` — 23/23 Passed)

| Check Category (`check_type`) | Checks | Passed | Failed | What Is Verified |
|---|---:|---:|---:|---|
| `ROW_COUNT` | 6 | 6 | 0 | Exact Silver-to-Gold row parity for `dim_date` (912), `dim_territory` (10), `dim_product` (293), `dim_customer WHERE IsCurrent` (18,148), `fact_sales` (56,046), and `fact_returns` (1,809). |
| `FOREIGN_KEY` | 7 | 7 | 0 | Zero orphan keys (`left_anti` count = 0) across all 4 `fact_sales` relationships and 3 `fact_returns` relationships. |
| `KEY` | 5 | 5 | 0 | `COUNT(*) == COUNT(DISTINCT key)` for `dim_customer.CustomerSK`, `dim_product.ProductKey`, `dim_territory.TerritoryKey`, `dim_date.DateKey`, and `fact_sales.SalesOrderLineKey`. |
| `HISTORY` | 1 | 1 | 0 | Zero invalid SCD Type 2 intervals in `dim_customer` (`invalid_history()` window check). |
| `QUANTITY` | 2 | 2 | 0 | Exact unit sum match: `fact_sales` (`84,174` units = `silver.sales`) and `fact_returns` (`1,828` units = `silver.returns`). |
| `FINANCIAL` | 2 | 2 | 0 | Zero null/non-positive/mismatched financial rows in `fact_sales` and `fact_returns` (`amount = UnitPrice * qty`, `cost = UnitCost * qty`, `profit = amount - cost`). |
| **Total** | **23** | **23** | **0** | **All automated Gold gates passed (`apply` run)** |

## 3. Gold-to-Power BI KPI Reconciliation

| KPI | Gold SQL Result | Power BI Report | Match |
|---|---:|---:|---|
| Total Revenue | `$24,914,586.82` | `$24,914,586.82` | Exact |
| Total Cost | `$14,456,871.39` | `$14,456,871.39` | Exact |
| Gross Profit | `$10,457,715.43` | `$10,457,715.43` | Exact |
| Profit Margin | `41.97%` | `41.97%` | Exact |
| Total Orders | `25,164` | `25,164` | Exact |
| Total Order Lines | `56,046` | `56,046` | Exact |
| Total Units Sold | `84,174` | `84,174` | Exact |
| Total Units Returned | `1,828` | `1,828` | Exact |
| Return Rate | `2.17%` | `2.17%` | Exact |
