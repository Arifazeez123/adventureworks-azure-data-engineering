# Gold Star Schema Design

The Gold layer models AdventureWorks retail operations as a **conformed star schema** with **4 shared dimension tables** and **2 fact tables**, connected via **7 active relationships**.

## Entity-Relationship Diagram

```mermaid
erDiagram
    dim_customer ||--o{ fact_sales : "CustomerSK"
    dim_product ||--o{ fact_sales : "ProductKey"
    dim_territory ||--o{ fact_sales : "TerritoryKey"
    dim_date ||--o{ fact_sales : "OrderDateKey -> DateKey"

    dim_product ||--o{ fact_returns : "ProductKey"
    dim_territory ||--o{ fact_returns : "TerritoryKey"
    dim_date ||--o{ fact_returns : "ReturnDateKey -> DateKey"

    dim_customer {
        string CustomerSK PK
        int CustomerKey
        string FullName
        date BirthDate
        string Gender
        string MaritalStatus
        decimal AnnualIncome
        string IncomeGroup
        int TotalChildren
        boolean HasChildren
        string EducationLevel
        string Occupation
        boolean HomeOwner
        string RowHash
        timestamp EffectiveFrom
        timestamp EffectiveTo
        boolean IsCurrent
    }

    dim_product {
        int ProductKey PK
        string ProductSKU
        int ProductCategoryKey
        string CategoryName
        int ProductSubcategoryKey
        string SubcategoryName
        string ProductName
        string ModelName
        decimal ProductCost
        decimal ProductPrice
        decimal UnitProfit
        decimal ProfitMarginPct
        decimal MarkupPct
    }

    dim_territory {
        int TerritoryKey PK
        string Region
        string Country
        string Continent
        string TerritoryLabel
    }

    dim_date {
        int DateKey PK
        date Date
        int Year
        int Quarter
        string QuarterName
        string YearQuarter
        int MonthNumber
        string MonthName
        string YearMonth
        boolean IsWeekend
        boolean IsWeekday
    }

    fact_sales {
        string SalesOrderLineKey PK
        string OrderNumber
        int OrderLineItem
        int OrderDateKey FK
        string CustomerSK FK
        int ProductKey FK
        int TerritoryKey FK
        date StockDate
        int OrderQuantity
        decimal UnitPrice
        decimal UnitCost
        decimal SalesAmount
        decimal TotalCost
        decimal GrossProfit
    }

    fact_returns {
        int ReturnDateKey FK
        int ProductKey FK
        int TerritoryKey FK
        int ReturnQuantity
        decimal UnitPrice
        decimal UnitCost
        decimal EstimatedReturnAmount
        decimal EstimatedReturnCost
        decimal EstimatedReturnProfit
    }
```

## Grain & Modelling Decisions

| Table | Type | Grain (One Row Represents) | Primary / Surrogate Key |
|---|---|---|---|
| `dim_customer` | Dimension (SCD2) | One version of a customer profile | `CustomerSK` (SHA-256 of `CustomerKey \| batch_id`); natural key `CustomerKey` |
| `dim_product` | Dimension | One product enriched with subcategory & category | `ProductKey` (unique `ProductSKU`) |
| `dim_territory` | Dimension | One sales territory | `TerritoryKey` |
| `dim_date` | Dimension | One calendar day (`2015-01-01` to `2017-06-30`, 912 days) | `DateKey` (`yyyyMMdd` integer) |
| `fact_sales` | Fact | One sales order line item | `SalesOrderLineKey` (`OrderNumber-OrderLineItem`) |
| `fact_returns` | Fact | One return occurrence (repeated rows preserved) | No natural/surrogate PK in source |

### Key Architectural Choices
- **Product Hierarchy Flattening**: `products`, `product_subcategories`, and `product_categories` are left-joined into a single denormalized `dim_product` table to eliminate snowflake joins in BI queries.
- **No Direct Fact-to-Fact Join**: `fact_sales` and `fact_returns` share `dim_product`, `dim_territory`, and `dim_date` and are never joined directly (which would cause Cartesian row multiplication).
- **Catalog Pricing Basis**: `fact_sales` (`SalesAmount`, `TotalCost`, `GrossProfit`) and `fact_returns` (`EstimatedReturnAmount`, `EstimatedReturnCost`, `EstimatedReturnProfit`) derive unit financials from `dim_product`. Returns carry `Estimated*` prefixes because source returns have no `CustomerKey`, `OrderNumber`, or refund amount.
