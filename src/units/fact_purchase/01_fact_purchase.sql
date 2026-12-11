CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_purchase') AS
WITH load_window AS (
    SELECT l.lineage_key, c.cutoff_time AS new_cutoff,
           CAST('2012-12-31 00:00:00' AS TIMESTAMP_NTZ) AS last_cutoff
    FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.integration_lineage') AS l
    INNER JOIN IDENTIFIER(:catalog || '.' || :gold_schema || '.integration_etl_cutoff') AS c
        ON l.table_name = c.table_name AND l.source_system_cutoff_time = c.cutoff_time
    WHERE l.table_name = 'Purchase' AND l.was_successful
    QUALIFY ROW_NUMBER() OVER (ORDER BY l.lineage_key DESC) = 1
), source_stock_items AS (
    SELECT StockItemID, QuantityPerOuter, ValidFrom, ValidTo
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.stockitems')
    WHERE _drop = :drop
    UNION ALL
    SELECT StockItemID, QuantityPerOuter, ValidFrom, ValidTo
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.stockitems_archive')
    WHERE _drop = :drop
), source_package_types AS (
    SELECT PackageTypeID, PackageTypeName, ValidFrom, ValidTo
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.packagetypes')
    WHERE _drop = :drop
    UNION ALL
    SELECT PackageTypeID, PackageTypeName, ValidFrom, ValidTo
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.packagetypes_archive')
    WHERE _drop = :drop
), purchase_lines AS (
    SELECT po.PurchaseOrderID, pol.PurchaseOrderLineID, po.OrderDate, po.SupplierID,
           pol.StockItemID, pol.PackageTypeID, pol.OrderedOuters, pol.ReceivedOuters,
           pol.IsOrderLineFinalized,
           GREATEST(po.LastEditedWhen, pol.LastEditedWhen) AS last_modified_when
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.purchaseorders') AS po
    INNER JOIN IDENTIFIER(:catalog || '.' || :bronze_schema || '.purchaseorderlines') AS pol
        ON po.PurchaseOrderID = pol.PurchaseOrderID AND pol._drop = :drop
    WHERE po._drop = :drop
), staged AS (
    SELECT p.*, p.OrderedOuters * si.QuantityPerOuter AS ordered_quantity,
           pt.PackageTypeName, w.lineage_key
    FROM purchase_lines AS p
    CROSS JOIN load_window AS w
    INNER JOIN source_stock_items AS si
        ON si.StockItemID = p.StockItemID
       AND si.ValidFrom <= w.new_cutoff AND w.new_cutoff < si.ValidTo
    INNER JOIN source_package_types AS pt
        ON pt.PackageTypeID = p.PackageTypeID
       AND pt.ValidFrom <= w.new_cutoff AND w.new_cutoff < pt.ValidTo
    WHERE p.last_modified_when > w.last_cutoff AND p.last_modified_when <= w.new_cutoff
), supplier_matches AS (
    SELECT p.PurchaseOrderLineID, s.supplier_key
    FROM staged AS p
    INNER JOIN IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_supplier') AS s
        ON s.wwi_supplier_id = p.SupplierID
       AND s.valid_from < p.last_modified_when AND p.last_modified_when <= s.valid_to
    QUALIFY ROW_NUMBER() OVER (PARTITION BY p.PurchaseOrderLineID ORDER BY s.valid_from) = 1
), stock_item_matches AS (
    SELECT p.PurchaseOrderLineID, s.stock_item_key
    FROM staged AS p
    INNER JOIN IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_stock_item') AS s
        ON s.wwi_stock_item_id = p.StockItemID
       AND s.valid_from < p.last_modified_when AND p.last_modified_when <= s.valid_to
    QUALIFY ROW_NUMBER() OVER (PARTITION BY p.PurchaseOrderLineID ORDER BY s.valid_from) = 1
)
SELECT CAST(ROW_NUMBER() OVER (ORDER BY p.PurchaseOrderID, p.PurchaseOrderLineID) AS BIGINT) AS purchase_key,
       CAST(d.date AS DATE) AS date_key,
       CAST(COALESCE(s.supplier_key, 0) AS INT) AS supplier_key,
       CAST(COALESCE(si.stock_item_key, 0) AS INT) AS stock_item_key,
       CAST(p.PurchaseOrderID AS INT) AS wwi_purchase_order_id,
       CAST(p.OrderedOuters AS INT) AS ordered_outers,
       CAST(p.ordered_quantity AS INT) AS ordered_quantity,
       CAST(p.ReceivedOuters AS INT) AS received_outers,
       CAST(p.PackageTypeName AS STRING) AS package,
       CAST(p.IsOrderLineFinalized AS BOOLEAN) AS is_order_finalized,
       CAST(p.lineage_key AS INT) AS lineage_key
FROM staged AS p
INNER JOIN IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_date') AS d ON d.date = p.OrderDate
LEFT JOIN supplier_matches AS s ON s.PurchaseOrderLineID = p.PurchaseOrderLineID
LEFT JOIN stock_item_matches AS si ON si.PurchaseOrderLineID = p.PurchaseOrderLineID;
