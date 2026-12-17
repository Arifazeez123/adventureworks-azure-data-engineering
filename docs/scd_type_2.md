# Slowly Changing Dimension Type 2 (`dim_customer`)

Implemented in [`automation/03_Gold_Dimensions.py`](../automation/03_Gold_Dimensions.py) (and originally developed/tested in [`notebooks/03_gold/03_AdventureWorks_Gold.py`](../notebooks/03_gold/03_AdventureWorks_Gold.py)).

## Design Overview
Customer attribute changes are tracked historically in `adventureworks.gold.dim_customer` using a **single atomic Delta `MERGE INTO`** pattern with SHA-256 change detection.

### Key & Tracking Columns
| Column | Generation / Behaviour |
|---|---|
| `CustomerKey` | Natural business key (`INT`). |
| `CustomerSK` | Surrogate version key: `SHA-256(concat_ws("|", CustomerKey, batch_id))`. |
| `RowHash` | `SHA-256` of `to_json(struct(*scd_columns), ignoreNullFields="false")`. |
| `EffectiveFrom` | UTC batch processing timestamp (`process_time`). |
| `EffectiveTo` | Exclusive UTC end timestamp (`NULL` for the active version; set to incoming `EffectiveFrom` upon expiration). |
| `IsCurrent` | `true` for the single active version per `CustomerKey`; `false` for expired historical versions. |

### Tracked Attributes (`scd_columns` — 12 Columns)
`Prefix`, `FirstName`, `LastName`, `BirthDate`, `MaritalStatus`, `Gender`, `EmailAddress`, `AnnualIncome`, `TotalChildren`, `EducationLevel`, `Occupation`, `HomeOwner`.

## SCD Type 2 Processing Logic

```mermaid
flowchart TD
    A["Read silver.customers +<br/>Derive IncomeGroup & HasChildren"] --> B["Compute SHA-256 RowHash<br/>over 12 scd_columns"]
    B --> C["Validate source uniqueness,<br/>existing SCD intervals & deletions"]
    C --> D["Read active target rows<br/>(IsCurrent = true)"]
    D --> E["Identify changed customers<br/>(NOT s.RowHash &lt;=&gt; t.RowHash)"]
    E --> F["Stage 1: All incoming rows<br/>with MergeKey = CustomerKey"]
    E --> G["Stage 2: Changed rows only<br/>with MergeKey = NULL"]
    F & G --> H["unionByName -> customer_scd_staging"]
    H --> I["Atomic MERGE INTO dim_customer<br/>ON t.CustomerKey = s.MergeKey AND t.IsCurrent = true"]
    I --> J{"Match & Hash Diff?"}
    J -->|"WHEN MATCHED AND NOT <=>"| K["Expire old row:<br/>IsCurrent = false, EffectiveTo = s.EffectiveFrom"]
    J -->|"WHEN NOT MATCHED<br/>(New customer OR MergeKey IS NULL)"| L["Insert new active version:<br/>IsCurrent = true, EffectiveTo = NULL"]
    K & L --> M["Post-merge invalid_history() check"]
```

## Safeguards & Edge-Case Guards
1. **Atomic Single-Statement Merge**: Expiring old versions and inserting replacement versions happen inside one Delta `MERGE INTO` transaction, avoiding split-write gaps where a customer could temporarily have zero or two active rows.
2. **Deletion Guard**: Before merging, `validate_inputs()` checks for customers present in `dim_customer WHERE IsCurrent` that are missing from `silver.customers` and raises `ValueError("Customer missing from snapshot. Resolve deletions before proceeding.")`.
3. **Timestamp & Batch Guards**: Rejects out-of-order `EffectiveFrom >= now` and requires a fresh `run_id` if input attributes changed.
4. **Interval Integrity (`invalid_history()`)**: Window function partitioned by `CustomerKey` ordered by `(EffectiveFrom, CustomerSK)` checks before and after merge that:
   - Required key/hash/timestamp fields are non-null
   - `IsCurrent` is `true` iff there is no subsequent version (`_next IS NULL`)
   - `EffectiveTo` equals the next version's `EffectiveFrom` (`eqNullSafe`) and `EffectiveTo > EffectiveFrom`.
5. **Development Verification**: Tested in `03_AdventureWorks_Gold.py` against `adventureworks.audit.dim_customer_scd_test` using a 5-customer sample, simulating an income increase (`+20,000` on `CustomerKey = 11000`) and a newly arriving customer.
