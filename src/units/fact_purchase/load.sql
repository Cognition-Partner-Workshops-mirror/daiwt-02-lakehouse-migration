CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_purchase') AS
WITH purchase_load(lineage_key, last_cutoff, new_cutoff) AS (
    VALUES (10, TIMESTAMP_NTZ '2012-12-31 00:00:00', TIMESTAMP_NTZ '2016-06-06 12:31:17')
),
purchase_lines AS (
    SELECT
        h.PurchaseOrderID AS order_id,
        l.PurchaseOrderLineID AS line_id,
        h.OrderDate AS order_date,
        h.SupplierID AS supplier_id,
        l.StockItemID AS stock_item_id,
        l.OrderedOuters AS ordered_outers,
        l.OrderedOuters * i.QuantityPerOuter AS ordered_quantity,
        l.ReceivedOuters AS received_outers,
        p.PackageTypeName AS package,
        l.IsOrderLineFinalized AS is_order_finalized,
        GREATEST(h.LastEditedWhen, l.LastEditedWhen) AS last_modified
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.purchaseorders') AS h
    INNER JOIN IDENTIFIER(:catalog || '.' || :bronze_schema || '.purchaseorderlines') AS l
        ON l.PurchaseOrderID = h.PurchaseOrderID AND l._drop = :drop
    INNER JOIN IDENTIFIER(:catalog || '.' || :bronze_schema || '.stockitems') AS i
        ON i.StockItemID = l.StockItemID AND i._drop = :drop
    INNER JOIN IDENTIFIER(:catalog || '.' || :bronze_schema || '.packagetypes') AS p
        ON p.PackageTypeID = l.PackageTypeID AND p._drop = :drop
    WHERE h._drop = :drop
),
staged AS (
    SELECT p.*, w.lineage_key
    FROM purchase_lines AS p
    CROSS JOIN purchase_load AS w
    WHERE p.last_modified > w.last_cutoff AND p.last_modified <= w.new_cutoff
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
    SELECT p.line_id, i.stock_item_key
    FROM staged AS p
    INNER JOIN IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_stock_item') AS i
        ON i.wwi_stock_item_id = p.stock_item_id
        AND p.last_modified > i.valid_from AND p.last_modified <= i.valid_to
    QUALIFY ROW_NUMBER() OVER (PARTITION BY p.line_id ORDER BY i.valid_from, i.stock_item_key) = 1
)
SELECT
    CAST(ROW_NUMBER() OVER (ORDER BY p.order_id, p.line_id) AS BIGINT) AS purchase_key,
    CAST(d.date AS DATE) AS date_key,
    CAST(COALESCE(s.supplier_key, 0) AS INT) AS supplier_key,
    CAST(COALESCE(i.stock_item_key, 0) AS INT) AS stock_item_key,
    CAST(p.order_id AS INT) AS wwi_purchase_order_id,
    CAST(p.ordered_outers AS INT) AS ordered_outers,
    CAST(p.ordered_quantity AS INT) AS ordered_quantity,
    CAST(p.received_outers AS INT) AS received_outers,
    CAST(p.package AS STRING) AS package,
    CAST(p.is_order_finalized AS BOOLEAN) AS is_order_finalized,
    CAST(p.lineage_key AS INT) AS lineage_key
FROM staged AS p
INNER JOIN IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_date') AS d
    ON d.date = p.order_date
LEFT JOIN supplier_versions AS s ON s.line_id = p.line_id
LEFT JOIN stock_item_versions AS i ON i.line_id = p.line_id;
