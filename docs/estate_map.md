# daiwt_02 estate map

The read-only landing manifest at `/Volumes/daiwt_02_mig_prod/landing/golden/manifest.json` matched the [checked-in copy](../golden/manifest.json) byte for byte. This plan uses **D0** (38 OLTP inputs, 18 warehouse/report outputs) because `estate.yml` enables D0 only. The manifest pins legacy commit `bb42a64450b60185ac7b9bab5863cbac43449c61`. D0 is a restored warehouse snapshot, not evidence that the current SSDT scripts or SSIS package ran for this capture. Use the [normalized manifest](../golden/normalized-manifest.json) for D0 column types and names.

## Units and dependencies

**0 standalone Silver units; 17 Gold units.** Each of the 13 `Integration.Get*Updates` extracts is in scope as the staging step of its matching Gold dimension or fact unit. The manifest contains no Silver/staging outputs, and the parity runner needs a manifest entry for every standalone output and cross-unit input. Keep the staging query in its owner unit (for example, as a CTE), rather than registering a second owner or inventing fixtures. This is the D0 plan; [the older Wave 0 plan](wave0/00-units.md) includes a standalone Silver layer and later drops.

1. **D0 control and calendar:** `integration_control`, `dim_date`.
2. **Historical dimensions:** the seven entity dimensions can run in parallel using D0 lineage and cutoff metadata.
3. **Facts:** the six facts can run in parallel once their specific dimension dependencies are ready. `report_customer_history` can also run as soon as `dim_customer` is ready.
4. **Sales report:** `report_sale_by_day` follows `fact_sale`.

```mermaid
flowchart TD
    integration_control
    dim_date
    integration_control --> dim_city
    integration_control --> dim_customer
    integration_control --> dim_employee
    integration_control --> dim_payment_method
    integration_control --> dim_stock_item
    integration_control --> dim_supplier
    integration_control --> dim_transaction_type
    integration_control --> fact_movement
    dim_date --> fact_movement
    dim_customer --> fact_movement
    dim_stock_item --> fact_movement
    dim_supplier --> fact_movement
    dim_transaction_type --> fact_movement
    integration_control --> fact_order
    dim_date --> fact_order
    dim_city --> fact_order
    dim_customer --> fact_order
    dim_employee --> fact_order
    dim_stock_item --> fact_order
    integration_control --> fact_purchase
    dim_date --> fact_purchase
    dim_stock_item --> fact_purchase
    dim_supplier --> fact_purchase
    integration_control --> fact_sale
    dim_date --> fact_sale
    dim_city --> fact_sale
    dim_customer --> fact_sale
    dim_employee --> fact_sale
    dim_stock_item --> fact_sale
    integration_control --> fact_stock_holding
    dim_stock_item --> fact_stock_holding
    integration_control --> fact_transaction
    dim_date --> fact_transaction
    dim_customer --> fact_transaction
    dim_payment_method --> fact_transaction
    dim_supplier --> fact_transaction
    dim_transaction_type --> fact_transaction
    fact_sale --> report_sale_by_day
    dim_customer --> report_customer_history
```

## Legacy jobs and parity targets

DailyETLMain is the native package for the paired extract/load tasks below. The migration repo's `golden/capture_sqlserver.py` documents the T-SQL dispatch path for later captures; the legacy `deployment/rds/estate.py` defines the two report queries. `integration_control` alone owns both control outputs. Its D0 dependency direction reflects consumers using the captured state; replay would allocate before loading and finalize after success, not introduce a circular table dependency.

| Legacy job or procedure | Unit | Target tables | Golden files |
|---|---|---|---|
| DailyETLMain run control | `integration_control` | `gold.integration_lineage`<br>`gold.integration_etl_cutoff` | `outputs/D0/tables/Integration.Lineage.csv`<br>`outputs/D0/tables/Integration.ETL_Cutoff.csv` |
| PopulateDateDimensionForYear | `dim_date` | `gold.dim_date` | `outputs/D0/tables/Dimension.Date.csv` |
| GetCityUpdates → MigrateStagedCityData | `dim_city` | `gold.dim_city` | `outputs/D0/tables/Dimension.City.csv` |
| GetCustomerUpdates → MigrateStagedCustomerData | `dim_customer` | `gold.dim_customer` | `outputs/D0/tables/Dimension.Customer.csv` |
| GetEmployeeUpdates → MigrateStagedEmployeeData | `dim_employee` | `gold.dim_employee` | `outputs/D0/tables/Dimension.Employee.csv` |
| GetPaymentMethodUpdates → MigrateStagedPaymentMethodData | `dim_payment_method` | `gold.dim_payment_method` | `outputs/D0/tables/Dimension.Payment_Method.csv` |
| GetStockItemUpdates → MigrateStagedStockItemData | `dim_stock_item` | `gold.dim_stock_item` | `outputs/D0/tables/Dimension.Stock_Item.csv` |
| GetSupplierUpdates → MigrateStagedSupplierData | `dim_supplier` | `gold.dim_supplier` | `outputs/D0/tables/Dimension.Supplier.csv` |
| GetTransactionTypeUpdates → MigrateStagedTransactionTypeData | `dim_transaction_type` | `gold.dim_transaction_type` | `outputs/D0/tables/Dimension.Transaction_Type.csv` |
| GetMovementUpdates → MigrateStagedMovementData | `fact_movement` | `gold.fact_movement` | `outputs/D0/tables/Fact.Movement.csv` |
| GetOrderUpdates → MigrateStagedOrderData | `fact_order` | `gold.fact_order` | `outputs/D0/tables/Fact.Order.csv` |
| GetPurchaseUpdates → MigrateStagedPurchaseData | `fact_purchase` | `gold.fact_purchase` | `outputs/D0/tables/Fact.Purchase.csv` |
| GetSaleUpdates → MigrateStagedSaleData | `fact_sale` | `gold.fact_sale` | `outputs/D0/tables/Fact.Sale.csv` |
| GetStockHoldingUpdates → MigrateStagedStockHoldingData | `fact_stock_holding` | `gold.fact_stock_holding` | `outputs/D0/tables/Fact.Stock_Holding.csv` |
| GetTransactionUpdates → MigrateStagedTransactionData | `fact_transaction` | `gold.fact_transaction` | `outputs/D0/tables/Fact.Transaction.csv` |
| export_golden: sale-by-day | `report_sale_by_day` | `gold.report_sale_by_day` | `outputs/D0/reports/sale-by-day.csv` |
| export_golden: customer-history | `report_customer_history` | `gold.report_customer_history` | `outputs/D0/reports/customer-history.csv` |

## T-SQL parity rules

- Distinguish three time boundaries: incremental extract is `(last_cutoff, new_cutoff]`; OLTP `FOR SYSTEM_TIME AS OF` reads `valid_from <= t < valid_to`; the five time-based fact loaders resolve warehouse dimension keys using `valid_from < t <= valid_to`, earliest Valid From first, fallback key 0. Stock Holding uses the latest Stock Item version instead.
- Keep `datetime2(7)` precision where it affects comparisons and golden rendering; Databricks timestamps keep only six fractional digits, so preserve the original representation or a lossless comparison key where required. Render date fields with style 23 and datetime values with style 121 per the manifest. Keep `\N` distinct from the empty string, and use fixed-scale decimal arithmetic. The order calculation rounds ties away from zero; avoid integer division where the legacy expression uses a decimal literal.
- Treat D0 as a historical baseline with original surrogate keys, validity ranges, and lineage association. Warehouse keys are not OLTP keys; do not infer new ones from the row sort order without verifying parity. Use the manifest as the authority for nondeterministic fields. Output keys are in `units.yml`; partitioned fact keys include their date column.

## Out of scope

- D1/D2 replays and downstream deployment/orchestration, including standalone Bronze/Silver materializations and integration or promotion work.
- The expanded SSIS tree (205 packages excluded by the capture), SQL Agent schedules and operations, Oracle ERP and partner-file ingests, and expanded warehouse/marts that have no D0 output.
- SSAS/Power BI and other downstream exports not captured as the two D0 parity reports.
