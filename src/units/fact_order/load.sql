CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_order') AS
WITH load_windows AS (
    SELECT l.lineage_key,
           LAG(l.source_system_cutoff_time, 1, TIMESTAMP_NTZ '2012-12-31 00:00:00')
               OVER (ORDER BY l.lineage_key) AS last_cutoff,
           l.source_system_cutoff_time AS new_cutoff
    FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.integration_lineage') AS l
    INNER JOIN IDENTIFIER(:catalog || '.' || :gold_schema || '.integration_etl_cutoff') AS c
        ON c.table_name = l.table_name
    WHERE l.table_name = 'Order' AND l.was_successful
      AND l.source_system_cutoff_time <= c.cutoff_time
), order_lines AS (
    SELECT o.OrderID, o.BackorderOrderID, o.OrderDate, o.CustomerID,
           o.SalespersonPersonID, o.PickedByPersonID, ol.OrderLineID, ol.StockItemID,
           ol.Description, ol.PackageTypeID, ol.Quantity, ol.UnitPrice, ol.TaxRate,
           CAST(ol.PickingCompletedWhen AS DATE) AS picked_date,
           GREATEST(o.LastEditedWhen, ol.LastEditedWhen) AS last_modified_when
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.orders') AS o
    INNER JOIN IDENTIFIER(:catalog || '.' || :bronze_schema || '.orderlines') AS ol
        ON o.OrderID = ol.OrderID AND ol._drop = :drop
    WHERE o._drop = :drop
), customers AS (
    SELECT CustomerID, DeliveryCityID, ValidFrom, ValidTo
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.customers')
    WHERE _drop = :drop
    UNION ALL
    SELECT CustomerID, DeliveryCityID, ValidFrom, ValidTo
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.customers_archive')
    WHERE _drop = :drop
), package_types AS (
    SELECT PackageTypeID, PackageTypeName, ValidFrom, ValidTo
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.packagetypes')
    WHERE _drop = :drop
    UNION ALL
    SELECT PackageTypeID, PackageTypeName, ValidFrom, ValidTo
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.packagetypes_archive')
    WHERE _drop = :drop
), staged AS (
    SELECT ol.*, w.lineage_key, c.DeliveryCityID, p.PackageTypeName,
           CAST(ROUND(ol.Quantity * ol.UnitPrice, 2) AS DECIMAL(18, 2)) AS net,
           CAST(ROUND(
               CAST(ol.Quantity * ol.UnitPrice * ol.TaxRate AS DECIMAL(30, 5))
                   * CAST(CAST(1 AS DECIMAL(1, 0)) / CAST(100.0 AS DECIMAL(4, 1)) AS DECIMAL(3, 2)),
               2
           ) AS DECIMAL(18, 2)) AS tax
    FROM order_lines AS ol
    INNER JOIN load_windows AS w
        ON w.last_cutoff < ol.last_modified_when AND ol.last_modified_when <= w.new_cutoff
    INNER JOIN customers AS c
        ON c.CustomerID = ol.CustomerID AND c.ValidFrom <= w.new_cutoff AND w.new_cutoff < c.ValidTo
    INNER JOIN package_types AS p
        ON p.PackageTypeID = ol.PackageTypeID AND p.ValidFrom <= w.new_cutoff AND w.new_cutoff < p.ValidTo
), numbered AS (
    SELECT s.*,
           ROW_NUMBER() OVER (ORDER BY s.lineage_key, s.OrderID, s.OrderLineID) AS order_key,
           MAX(s.lineage_key) OVER (PARTITION BY s.OrderID) AS latest_lineage_key
    FROM staged AS s
), retained AS (
    SELECT * FROM numbered WHERE lineage_key = latest_lineage_key
), city_matches AS (
    SELECT o.order_key, d.city_key
    FROM retained AS o
    INNER JOIN IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_city') AS d
        ON d.wwi_city_id = o.DeliveryCityID
       AND d.valid_from < o.last_modified_when AND o.last_modified_when <= d.valid_to
    QUALIFY ROW_NUMBER() OVER (PARTITION BY o.order_key ORDER BY d.valid_from, d.city_key) = 1
), customer_matches AS (
    SELECT o.order_key, d.customer_key
    FROM retained AS o
    INNER JOIN IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_customer') AS d
        ON d.wwi_customer_id = o.CustomerID
       AND d.valid_from < o.last_modified_when AND o.last_modified_when <= d.valid_to
    QUALIFY ROW_NUMBER() OVER (PARTITION BY o.order_key ORDER BY d.valid_from, d.customer_key) = 1
), stock_item_matches AS (
    SELECT o.order_key, d.stock_item_key
    FROM retained AS o
    INNER JOIN IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_stock_item') AS d
        ON d.wwi_stock_item_id = o.StockItemID
       AND d.valid_from < o.last_modified_when AND o.last_modified_when <= d.valid_to
    QUALIFY ROW_NUMBER() OVER (PARTITION BY o.order_key ORDER BY d.valid_from, d.stock_item_key) = 1
), employee_matches AS (
    SELECT o.order_key, d.wwi_employee_id, d.employee_key
    FROM retained AS o
    INNER JOIN IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_employee') AS d
        ON (d.wwi_employee_id = o.SalespersonPersonID OR d.wwi_employee_id = o.PickedByPersonID)
       AND d.valid_from < o.last_modified_when AND o.last_modified_when <= d.valid_to
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY o.order_key, d.wwi_employee_id ORDER BY d.valid_from, d.employee_key
    ) = 1
)
SELECT CAST(o.order_key AS BIGINT) AS order_key,
       CAST(COALESCE(c.city_key, 0) AS INT) AS city_key,
       CAST(COALESCE(cu.customer_key, 0) AS INT) AS customer_key,
       CAST(COALESCE(si.stock_item_key, 0) AS INT) AS stock_item_key,
       CAST(d.date AS DATE) AS order_date_key,
       CAST(o.picked_date AS DATE) AS picked_date_key,
       CAST(COALESCE(s.employee_key, 0) AS INT) AS salesperson_key,
       CAST(COALESCE(p.employee_key, 0) AS INT) AS picker_key,
       CAST(o.OrderID AS INT) AS wwi_order_id,
       CAST(o.BackorderOrderID AS INT) AS wwi_backorder_id,
       CAST(o.Description AS STRING) AS description,
       CAST(o.PackageTypeName AS STRING) AS package,
       CAST(o.Quantity AS INT) AS quantity,
       CAST(o.UnitPrice AS DECIMAL(18, 2)) AS unit_price,
       CAST(o.TaxRate AS DECIMAL(18, 3)) AS tax_rate,
       CAST(o.net AS DECIMAL(18, 2)) AS total_excluding_tax,
       CAST(o.tax AS DECIMAL(18, 2)) AS tax_amount,
       CAST(o.net + o.tax AS DECIMAL(18, 2)) AS total_including_tax,
       CAST(o.lineage_key AS INT) AS lineage_key
FROM retained AS o
INNER JOIN IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_date') AS d
    ON d.date = o.OrderDate
LEFT JOIN city_matches AS c ON c.order_key = o.order_key
LEFT JOIN customer_matches AS cu ON cu.order_key = o.order_key
LEFT JOIN stock_item_matches AS si ON si.order_key = o.order_key
LEFT JOIN employee_matches AS s ON s.order_key = o.order_key AND s.wwi_employee_id = o.SalespersonPersonID
LEFT JOIN employee_matches AS p ON p.order_key = o.order_key AND p.wwi_employee_id = o.PickedByPersonID;
