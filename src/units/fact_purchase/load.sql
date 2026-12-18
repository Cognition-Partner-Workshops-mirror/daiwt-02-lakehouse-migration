CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_purchase') AS
WITH purchase_lines AS (
    SELECT
        po.PurchaseOrderID AS order_id,
        pol.PurchaseOrderLineID AS line_id,
        po.OrderDate AS order_date,
        po.SupplierID AS supplier_id,
        pol.StockItemID AS stock_item_id,
        pol.OrderedOuters AS ordered_outers,
        pol.OrderedOuters * si.QuantityPerOuter AS ordered_quantity,
        pol.ReceivedOuters AS received_outers,
        pt.PackageTypeName AS package,
        pol.IsOrderLineFinalized AS is_order_finalized,
        GREATEST(pol.LastEditedWhen, po.LastEditedWhen) AS last_modified
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.purchaseorders') AS po
    INNER JOIN IDENTIFIER(:catalog || '.' || :bronze_schema || '.purchaseorderlines') AS pol
        ON po.PurchaseOrderID = pol.PurchaseOrderID AND pol._drop = :drop
    INNER JOIN IDENTIFIER(:catalog || '.' || :bronze_schema || '.stockitems') AS si
        ON pol.StockItemID = si.StockItemID AND si._drop = :drop
    INNER JOIN IDENTIFIER(:catalog || '.' || :bronze_schema || '.packagetypes') AS pt
        ON pol.PackageTypeID = pt.PackageTypeID AND pt._drop = :drop
    WHERE po._drop = :drop
),
staged AS (
    SELECT *
    FROM purchase_lines
    WHERE last_modified > TIMESTAMP_NTZ '2012-12-31 00:00:00'
      AND last_modified <= TIMESTAMP_NTZ '2016-06-06 12:31:17'
),
supplier_versions AS (
    SELECT p.line_id, s.supplier_key
    FROM staged AS p
    INNER JOIN IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_supplier') AS s
        ON s.wwi_supplier_id = p.supplier_id
       AND p.last_modified > s.valid_from AND p.last_modified <= s.valid_to
    QUALIFY ROW_NUMBER() OVER (PARTITION BY p.line_id ORDER BY s.valid_from, s.supplier_key) = 1
),
stock_item_versions AS (
    SELECT p.line_id, si.stock_item_key
    FROM staged AS p
    INNER JOIN IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_stock_item') AS si
        ON si.wwi_stock_item_id = p.stock_item_id
       AND p.last_modified > si.valid_from AND p.last_modified <= si.valid_to
    QUALIFY ROW_NUMBER() OVER (PARTITION BY p.line_id ORDER BY si.valid_from, si.stock_item_key) = 1
)
SELECT
    CAST(ROW_NUMBER() OVER (ORDER BY p.order_id, p.line_id) AS BIGINT) AS purchase_key,
    CAST(p.order_date AS DATE) AS date_key,
    CAST(COALESCE(s.supplier_key, 0) AS INT) AS supplier_key,
    CAST(COALESCE(si.stock_item_key, 0) AS INT) AS stock_item_key,
    CAST(p.order_id AS INT) AS wwi_purchase_order_id,
    CAST(p.ordered_outers AS INT) AS ordered_outers,
    CAST(p.ordered_quantity AS INT) AS ordered_quantity,
    CAST(p.received_outers AS INT) AS received_outers,
    CAST(p.package AS STRING) AS package,
    CAST(p.is_order_finalized AS BOOLEAN) AS is_order_finalized,
    CAST(10 AS INT) AS lineage_key
FROM staged AS p
LEFT JOIN supplier_versions AS s ON s.line_id = p.line_id
LEFT JOIN stock_item_versions AS si ON si.line_id = p.line_id;
