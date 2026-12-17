# Purchasing & Stock — discovery assessment

**Discovery only.** No deployment, fixture capture, migration implementation, or merge.

[Open or download the standalone lineage HTML](purchasing_stock_lineage.html) to switch between the legacy SSIS execution order and target data dependencies.

## Scope and fixture authority

The frozen D0 fixture contract follows the native [DailyETLMain.dtsx](https://github.com/Cognition-Partner-Workshops-mirror/daiwt-02-enterprise-etl/blob/bb42a64450b60185ac7b9bab5863cbac43449c61/wwi-ssis/wwi-ssis/DailyETLMain.dtsx) flow. The legacy checkout and D0 source pin are both `bb42a64450b60185ac7b9bab5863cbac43449c61`. The Databricks production volume manifest was read only and matched `golden/normalized-manifest.json` byte for byte.

The discovery covers six business outputs (Stock Item, Supplier, Movement, Purchase, Stock Holding, and the combined Transaction fact) plus three shared lookup dimensions and the Date reference required by the legacy date foreign keys. There is one unit per output-owning SSIS sequence/task; staging and the shared control tables are not assigned duplicate unit ownership. The historical [wave-0 plan](wave0/00-units.md) has a separate silver breakdown; this inventory is a D0 discovery handoff, not an executable unit registry.

## Target data dependencies

The waves are topological levels of the target table graph, not SSIS sequence positions. Wave 1 contains six dimensions/reference tables; wave 2 contains four independent facts. Solid edges are dimension key lookups; dotted edges are Date foreign keys declared in legacy DDL, not reads in the loader SQL. Date values are derived in the extracts. No fact reads another fact. Shared lineage/cutoff state is a cross-cutting prerequisite not represented as business edges.

```mermaid
flowchart LR
    dim_date["gold.dim_date"]
    dim_customer["gold.dim_customer"]
    dim_payment_method["gold.dim_payment_method"]
    dim_stock_item["gold.dim_stock_item"]
    dim_supplier["gold.dim_supplier"]
    dim_transaction_type["gold.dim_transaction_type"]
    fact_movement["gold.fact_movement"]
    dim_stock_item --> fact_movement
    dim_supplier --> fact_movement
    dim_customer --> fact_movement
    dim_transaction_type --> fact_movement
    dim_date -. Date FK .-> fact_movement
    class fact_movement wave2
    fact_purchase["gold.fact_purchase"]
    dim_supplier --> fact_purchase
    dim_stock_item --> fact_purchase
    dim_date -. Date FK .-> fact_purchase
    class fact_purchase wave2
    fact_stock_holding["gold.fact_stock_holding"]
    dim_stock_item --> fact_stock_holding
    class fact_stock_holding wave2
    fact_transaction["gold.fact_transaction"]
    dim_customer --> fact_transaction
    dim_supplier --> fact_transaction
    dim_transaction_type --> fact_transaction
    dim_payment_method --> fact_transaction
    dim_date -. Date FK .-> fact_transaction
    class fact_transaction wave2
    classDef default fill:#dbeafe,color:#172554,stroke:#60a5fa
    classDef wave2 fill:#ccfbf1,color:#134e4a,stroke:#2dd4bf
```

### Owned outputs and frozen D0 coverage

| SSIS sequence / task | Unit | Scope | Wave | Legacy → target table | D0 file (rows) |
|---|---|---|---:|---|---|
| Ensure Date Dimension includes current year | `dim_date` | reference | 1 | `Dimension.Date` → `gold.dim_date` | [`Dimension.Date.csv`](../golden/outputs/D0/tables/Dimension.Date.csv) (1,461) |
| Load Customer Dimension | `dim_customer` | shared | 1 | `Dimension.Customer` → `gold.dim_customer` | [`Dimension.Customer.csv`](../golden/outputs/D0/tables/Dimension.Customer.csv) (403) |
| Load Payment Method Dimension | `dim_payment_method` | shared | 1 | `Dimension.Payment Method` → `gold.dim_payment_method` | [`Dimension.Payment_Method.csv`](../golden/outputs/D0/tables/Dimension.Payment_Method.csv) (6) |
| Load Stock Item Dimension | `dim_stock_item` | domain | 1 | `Dimension.Stock Item` → `gold.dim_stock_item` | [`Dimension.Stock_Item.csv`](../golden/outputs/D0/tables/Dimension.Stock_Item.csv) (672) |
| Load Supplier Dimension | `dim_supplier` | domain | 1 | `Dimension.Supplier` → `gold.dim_supplier` | [`Dimension.Supplier.csv`](../golden/outputs/D0/tables/Dimension.Supplier.csv) (28) |
| Load Transaction Type Dimension | `dim_transaction_type` | shared | 1 | `Dimension.Transaction Type` → `gold.dim_transaction_type` | [`Dimension.Transaction_Type.csv`](../golden/outputs/D0/tables/Dimension.Transaction_Type.csv) (15) |
| Load Movement Fact | `fact_movement` | domain | 2 | `Fact.Movement` → `gold.fact_movement` | [`Fact.Movement.csv`](../golden/outputs/D0/tables/Fact.Movement.csv) (236,667) |
| Load Purchase Fact | `fact_purchase` | domain | 2 | `Fact.Purchase` → `gold.fact_purchase` | [`Fact.Purchase.csv`](../golden/outputs/D0/tables/Fact.Purchase.csv) (8,367) |
| Load Stock Holding Fact | `fact_stock_holding` | domain | 2 | `Fact.Stock Holding` → `gold.fact_stock_holding` | [`Fact.Stock_Holding.csv`](../golden/outputs/D0/tables/Fact.Stock_Holding.csv) (227) |
| Load Transaction Fact | `fact_transaction` | domain | 2 | `Fact.Transaction` → `gold.fact_transaction` | [`Fact.Transaction.csv`](../golden/outputs/D0/tables/Fact.Transaction.csv) (99,585) |

Coverage: **10/10 listed units** (6/6 domain and 4/4 shared/reference). Availability is not evidence of migration parity.

### Source → staging inventory

Source tables are in `WideWorldImporters`; all stages and legacy output tables are in `WideWorldImportersDW`. Each temporal table listed with “+ archive” also reads its corresponding `_Archive` rows through explicit history reads or `FOR SYSTEM_TIME AS OF`.

| Unit | OLTP source tables | Native extract → staging → load |
|---|---|---|
| `dim_date` | UTC year and calendar function; no OLTP table | `Integration.PopulateDateDimensionForYear` → `Integration.GenerateDateDimensionColumns`; no staging |
| `dim_customer` | `Sales.Customers` + archive, `Sales.CustomerCategories` + archive, `Sales.BuyingGroups` + archive, `Application.People` + archive | `Integration.GetCustomerUpdates` → `Integration.Customer_Staging` → `Integration.MigrateStagedCustomerData` |
| `dim_payment_method` | `Application.PaymentMethods` + archive | `Integration.GetPaymentMethodUpdates` → `Integration.PaymentMethod_Staging` → `Integration.MigrateStagedPaymentMethodData` |
| `dim_stock_item` | `Warehouse.StockItems` + archive, `Warehouse.Colors` + archive, `Warehouse.PackageTypes` + archive | `Integration.GetStockItemUpdates` → `Integration.StockItem_Staging` → `Integration.MigrateStagedStockItemData` |
| `dim_supplier` | `Purchasing.Suppliers` + archive, `Purchasing.SupplierCategories` + archive, `Application.People` + archive | `Integration.GetSupplierUpdates` → `Integration.Supplier_Staging` → `Integration.MigrateStagedSupplierData` |
| `dim_transaction_type` | `Application.TransactionTypes` + archive | `Integration.GetTransactionTypeUpdates` → `Integration.TransactionType_Staging` → `Integration.MigrateStagedTransactionTypeData` |
| `fact_movement` | `Warehouse.StockItemTransactions` | `Integration.GetMovementUpdates` → `Integration.Movement_Staging` → `Integration.MigrateStagedMovementData` |
| `fact_purchase` | `Purchasing.PurchaseOrders`, `Purchasing.PurchaseOrderLines`, `Warehouse.StockItems`, `Warehouse.PackageTypes` | `Integration.GetPurchaseUpdates` → `Integration.Purchase_Staging` → `Integration.MigrateStagedPurchaseData` |
| `fact_stock_holding` | `Warehouse.StockItemHoldings` | `Integration.GetStockHoldingUpdates` → `Integration.StockHolding_Staging` → `Integration.MigrateStagedStockHoldingData` |
| `fact_transaction` | `Sales.CustomerTransactions`, `Sales.Invoices`, `Purchasing.SupplierTransactions` | `Integration.GetTransactionUpdates` → `Integration.Transaction_Staging` → `Integration.MigrateStagedTransactionData` |

See [units.yml](units.yml) for full source paths, output keys, and dialect notes. SQL Server temporal source lookups use `[ValidFrom, ValidTo)`; the fact key lookups use `(Valid From, Valid To]` with unknown key 0 (Stock Holding instead picks the latest version). Preserve date-only keys, timestamp precision, decimal scale, and the distinction between SQL NULL and an empty string.

## Legacy SSIS execution order

The following lists follow actual `DTS:PrecedenceConstraint` From/To IDs, not XML declaration order. All displayed links are success constraints. The complete package spine is shown to preserve real adjacency; context-only sequences do not become discovery units.

Calculate ETL Cutoff Time backup → Trim Any Milliseconds → Ensure Date Dimension includes current year → Load City Dimension → Load Customer Dimension → Load Employee Dimension → Load Payment Method Dimension → Load Stock Item Dimension → Load Supplier Dimension → Load Transaction Type Dimension → Load Movement Fact → Load Order Fact → Load Purchase Fact → Load Sale Fact → Load Stock Holding Fact → Load Transaction Fact

The cutoff expression sets UTC now minus five minutes; the next expression removes millisecond precision. The Date task executes the calendar population proc against the DW. For the staged sequences, `Integration.GetLineageKey` inserts a row in `Integration.Lineage`; `Integration.GetLastETLCutoffTime` reads `Integration.[ETL Cutoff]`. The final load reads stage rows, writes its destination and updates both shared control tables. For Stock Holding, the cutoff task exists in SSIS but its extract consumes no cutoff parameters. D0 is a frozen T-SQL capture, not an execution of the SSIS binary.

| In-scope sequence | Internal precedence: exact SSIS task names in order |
|---|---|
| Load Customer Dimension | `Set TableName to Customer` → `Get Lineage Key` → `Truncate Customer_Staging` → `Get Last Customer ETL Cutoff Time` → `Extract Updated Customer Data to Staging` → `Migrate Staged Customer Data` |
| Load Payment Method Dimension | `Set TableName to Payment Method` → `Get Lineage Key` → `Truncate PaymentMethod_Staging` → `Get Last Payment Method ETL Cutoff Time` → `Extract Updated Payment Method Data to Staging` → `Migrate Staged Payment Method Data` |
| Load Stock Item Dimension | `Set TableName to Stock Item` → `Get Lineage Key` → `Truncate StockItem_Staging` → `Get Last Stock Item ETL Cutoff Time` → `Extract Updated Stock Item Data to Staging` → `Migrate Staged Stock Item Data` |
| Load Supplier Dimension | `Set TableName to Supplier` → `Get Lineage Key` → `Truncate Supplier_Staging` → `Get Last Supplier ETL Cutoff Time` → `Extract Updated Supplier Data to Staging` → `Migrate Staged Supplier Data` |
| Load Transaction Type Dimension | `Set TableName to Transaction Type` → `Get Lineage Key` → `Truncate TransactionType_Staging` → `Get Last Transaction Type ETL Cutoff Time` → `Extract Updated Transaction Type Data to Staging` → `Migrate Staged Transaction Type Data` |
| Load Movement Fact | `Set TableName to Movement` → `Get Lineage Key` → `Truncate Movement_Staging` → `Get Last Movement ETL Cutoff Time` → `Extract Updated Movement Data to Staging` → `Migrate Staged Movement Data` |
| Load Purchase Fact | `Set TableName to Purchase` → `Get Lineage Key` → `Truncate Purchase_Staging` → `Get Last Movement ETL Cutoff Time` → `Extract Updated Purchase Data to Staging` → `Migrate Staged Purchase Data` |
| Load Stock Holding Fact | `Set TableName to Stock Holding` → `Get Lineage Key` → `Truncate StockHolding_Staging` → `Get Last Movement ETL Cutoff Time` → `Extract All Stock Holding Data to Staging` → `Migrate Staged Stock Holding Data` |
| Load Transaction Fact | `Set TableName to Transaction` → `Get Lineage Key` → `Truncate Transaction_Staging` → `Get Last Movement ETL Cutoff Time` → `Extract Updated Transaction Data to Staging` → `Migrate Staged Transaction Data` |

## Boundaries and gaps

- Other native loads (City, Employee, Order, Sale), reports, and estate-wide Integration outputs are not owned by this domain. City, Employee, Order and Sale appear only to keep the SSIS control flow faithful.
- The expanded SQL Server Agent/SSIS estate is a separate execution path. `sqlserver/agent/10_job_WWI_Daily_ETL.sql` dispatches `ssis/00_orchestration/Master_Daily_ETL.dtsx`, not `DailyETLMain.dtsx`. Its Oracle purchasing/supplier/receipt extracts, stock movement/transfer extracts, staging and quality packages, expanded dimensions/facts, inventory and procurement marts, and related aggregates have no verified D0 contract for that package path. A name shared with a native destination does not establish coverage. See [the existing orchestration inventory](wave0/04-orchestration-mapping.md) for its roots and plan.
- D1/D2 captures exist in the repository but are not enabled in the normalized migration-ci baseline. Incremental replay, live SSIS execution, and Databricks parity remain unverified and are not part of discovery.
