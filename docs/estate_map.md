# daiwt_02 Estate Map

Legacy estate: `Cognition-Partner-Workshops-mirror/daiwt-02-enterprise-etl` (`bb42a64450b60185ac7b9bab5863cbac43449c61`)
Source dialect: T-SQL (SQL Server 2022)
Golden contract: `golden/normalized-manifest.json` (`D0`: 38 bronze inputs, 18 gold outputs)

## Dependency Graph

All 18 golden outputs target the `gold` schema (`migration_ci/model.py` requires `output.table` schema to match `unit.layer`), so all 17 migration units are declared at `layer: gold`. At runtime (`bundle.py`), Databricks derives the task DAG from SQL table references: `land_bronze` → dimensions & control → facts → reports → `parity`.

```mermaid
flowchart LR
    B[(land_bronze<br/>38 bronze.* tables)]

    IC[integration_control<br/>gold.integration_etl_cutoff<br/>gold.integration_lineage]
    DD[dim_date<br/>gold.dim_date]
    DCi[dim_city<br/>gold.dim_city]
    DCu[dim_customer<br/>gold.dim_customer]
    DE[dim_employee<br/>gold.dim_employee]
    DPM[dim_payment_method<br/>gold.dim_payment_method]
    DSI[dim_stock_item<br/>gold.dim_stock_item]
    DSu[dim_supplier<br/>gold.dim_supplier]
    DTT[dim_transaction_type<br/>gold.dim_transaction_type]

    FM[fact_movement<br/>gold.fact_movement]
    FO[fact_order<br/>gold.fact_order]
    FP[fact_purchase<br/>gold.fact_purchase]
    FS[fact_sale<br/>gold.fact_sale]
    FSH[fact_stock_holding<br/>gold.fact_stock_holding]
    FT[fact_transaction<br/>gold.fact_transaction]

    RS[report_sale_by_day<br/>gold.report_sale_by_day]
    RC[report_customer_history<br/>gold.report_customer_history]

    P([parity])

    B --> DCi & DCu & DE & DPM & DSI & DSu & DTT
    B --> FM & FO & FP & FS & FSH & FT
    B -.-> IC & DD

    DSI & DCu & DSu & DTT --> FM
    DCi & DCu & DSI & DE --> FO
    DSu & DSI --> FP
    DCi & DCu & DSI & DE --> FS
    DSI --> FSH
    DCu & DSu & DTT & DPM --> FT

    FS --> RS
    DCu --> RC

    IC & DD & FM & FO & FP & FSH & FT & RS & RC --> P
```

## Unit Inventory

| Legacy Job | Unit | Layer | Target Table(s) | Golden File(s) | Upstream Units |
|---|---|---|---|---|---|
| Integration Control (`GetLineageKey` / `GetLastETLCutoffTime`) | `integration_control` | gold | `gold.integration_etl_cutoff`, `gold.integration_lineage` | `outputs/D0/tables/Integration.ETL_Cutoff.csv`, `outputs/D0/tables/Integration.Lineage.csv` | — |
| Populate Date Dimension (`PopulateDateDimensionForYear`) | `dim_date` | gold | `gold.dim_date` | `outputs/D0/tables/Dimension.Date.csv` | — |
| Load City Dimension (`GetCityUpdates` → `MigrateStagedCityData`) | `dim_city` | gold | `gold.dim_city` | `outputs/D0/tables/Dimension.City.csv` | — |
| Load Customer Dimension (`GetCustomerUpdates` → `MigrateStagedCustomerData`) | `dim_customer` | gold | `gold.dim_customer` | `outputs/D0/tables/Dimension.Customer.csv` | — |
| Load Employee Dimension (`GetEmployeeUpdates` → `MigrateStagedEmployeeData`) | `dim_employee` | gold | `gold.dim_employee` | `outputs/D0/tables/Dimension.Employee.csv` | — |
| Load Payment Method Dimension (`GetPaymentMethodUpdates` → `MigrateStagedPaymentMethodData`) | `dim_payment_method` | gold | `gold.dim_payment_method` | `outputs/D0/tables/Dimension.Payment_Method.csv` | — |
| Load Stock Item Dimension (`GetStockItemUpdates` → `MigrateStagedStockItemData`) | `dim_stock_item` | gold | `gold.dim_stock_item` | `outputs/D0/tables/Dimension.Stock_Item.csv` | — |
| Load Supplier Dimension (`GetSupplierUpdates` → `MigrateStagedSupplierData`) | `dim_supplier` | gold | `gold.dim_supplier` | `outputs/D0/tables/Dimension.Supplier.csv` | — |
| Load Transaction Type Dimension (`GetTransactionTypeUpdates` → `MigrateStagedTransactionTypeData`) | `dim_transaction_type` | gold | `gold.dim_transaction_type` | `outputs/D0/tables/Dimension.Transaction_Type.csv` | — |
| Load Movement Fact (`GetMovementUpdates` → `MigrateStagedMovementData`) | `fact_movement` | gold | `gold.fact_movement` | `outputs/D0/tables/Fact.Movement.csv` | `dim_stock_item`, `dim_customer`, `dim_supplier`, `dim_transaction_type` |
| Load Order Fact (`GetOrderUpdates` → `MigrateStagedOrderData`) | `fact_order` | gold | `gold.fact_order` | `outputs/D0/tables/Fact.Order.csv` | `dim_city`, `dim_customer`, `dim_stock_item`, `dim_employee` |
| Load Purchase Fact (`GetPurchaseUpdates` → `MigrateStagedPurchaseData`) | `fact_purchase` | gold | `gold.fact_purchase` | `outputs/D0/tables/Fact.Purchase.csv` | `dim_supplier`, `dim_stock_item` |
| Load Sale Fact (`GetSaleUpdates` → `MigrateStagedSaleData`) | `fact_sale` | gold | `gold.fact_sale` | `outputs/D0/tables/Fact.Sale.csv` | `dim_city`, `dim_customer`, `dim_stock_item`, `dim_employee` |
| Load Stock Holding Fact (`GetStockHoldingUpdates` → `MigrateStagedStockHoldingData`) | `fact_stock_holding` | gold | `gold.fact_stock_holding` | `outputs/D0/tables/Fact.Stock_Holding.csv` | `dim_stock_item` |
| Load Transaction Fact (`GetTransactionUpdates` → `MigrateStagedTransactionData`) | `fact_transaction` | gold | `gold.fact_transaction` | `outputs/D0/tables/Fact.Transaction.csv` | `dim_customer`, `dim_supplier`, `dim_transaction_type`, `dim_payment_method` |
| Report - Sale By Day | `report_sale_by_day` | gold | `gold.report_sale_by_day` | `outputs/D0/reports/sale-by-day.csv` | `fact_sale` |
| Report - Customer History | `report_customer_history` | gold | `gold.report_customer_history` | `outputs/D0/reports/customer-history.csv` | `dim_customer` |

## Out of Scope

The following directories in `daiwt-02-enterprise-etl` have no golden outputs in `golden/normalized-manifest.json` and are excluded from migration:

- `ssis/` — 205 expanded SSIS packages (`00_orchestration`..`99_maintenance`) whose `etl.*`/`stg.*`/`ref.*`/`work.*` procedures are absent from the live SQL Server databases.
- `sqlserver/` — expanded staging, control, reference, aggregate, `Report.vw_*` views, and SQL Server Agent scripts not deployed on the live server.
- `oracle/` — simulated Oracle ERP (`WWIGERP`) schemas and PL/SQL objects.
- `power-bi-dashboards/`, `wwi-ssasmd/`, `wwi-app/`, `wwi-azure-functions/` — BI/application artifacts with no golden outputs.
