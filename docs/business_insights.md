# Business Insights & Analytical Findings

All figures below are validated across `adventureworks.gold` SQL queries and the 5-page Power BI Desktop report covering the **January 2015 to June 2017** reporting period (`2015-01-01` to `2017-06-30`).

## 1. Executive Summary Metrics
- **Total Revenue**: `$24,914,586.82` across **25,164 orders** (`56,046` order lines; `84,174` units sold).
- **Total Cost & Profitability**: `$14,456,871.39` total cost yielding **`$10,457,715.43` gross profit** (**`41.97%` profit margin**).
- **Average Unit Economics**: `$295.99` average selling price and `$124.24` gross profit per unit sold.
- **Seasonality & Growth**: Monthly revenue rose sharply from mid-2016 through June 2017, peaking above `$1.8M/month` in Q2 2017 (note: 2017 data ends on June 30, 2017).

## 2. Product & Category Performance
- **Bikes Dominate Revenue**: Bikes account for `$23,642,495.10` (`94.9%` of total revenue) across `13,929` units at a `41.14%` margin. Top-selling models are `Mountain-200 Black, 46`, `Mountain-200 Black, 42`, and `Mountain-200 Silver, 38`.
- **High-Margin Accessories & Clothing**: Accessories generate `$906,673.11` across `57,809` units with the highest category margin (`62.84%`), while Clothing contributes `$365,418.62` (`44.27%` margin).
- **Catalog Utilization**: Out of **293** catalog products, **130** products generated sales (`163` products—primarily `Components`—had zero direct retail sales in `fact_sales`).

## 3. Customer Behaviour
- **Customer Base**: `17,416` active purchasing customers out of `18,148` customers in `dim_customer`, averaging `1.44` orders and `$1.43K` revenue per customer.
- **Retention**: **33.63%** (`~5,857` / `6K`) are repeat buyers with more than one order.
- **Demographics**:
  - **Income Segments**: `Middle Income` ($40K–$80K) contributes the largest revenue share (~`$11.5M+`), followed by `High Income` and `Low Income`.
  - **Occupations**: `Professional` leads revenue (`$84.66L` / `$8,466,167.69` across `5,219` customers, `36.88%` repeat rate), while `Management` shows the highest repeat rate (`37.71%`).
  - **Gender & Education**: Roughly balanced between Male (`50.33%`) and Female (`48.96%`), with `0.71%` (`130` customers) preserved as `Unknown`. `Bachelors` and `Partial College` lead active customer counts.

## 4. Geographic Distribution
- **North America**: `$9,708,245.23` (`38.97%` of revenue, `42.46%` margin, `40,717` units).
- **Europe**: `$7,789,885.39` (`31.27%` of revenue, `41.83%` margin, `25,506` units).
- **Pacific (Australia)**: `$7,416,456.20` (`29.77%` of revenue, `41.49%` margin, `17,951` units).

## 5. Returns Analysis (Catalog-Price Estimates)
- **Overall Return Rate**: `1,828` units returned across `124` products (`2.17%` of `84,174` units sold), leaving `82,346` net units.
- **Estimated Return Value**: `$765,277.84` (calculated from `ReturnQuantity * catalog ProductPrice`).
- **Category Return Profile**: `Bikes` carry the highest return rate (`3.08%`, `429` units, `$733,553.29` estimated value) while `Accessories` have the highest volume (`1,130` units, `1.95%` rate), led by `Water Bottle - 30 oz.` and `Patch Kit/8 Patches`.
