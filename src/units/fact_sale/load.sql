CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_sale') AS
WITH sale_run AS (
    SELECT l.lineage_key, CAST(c.cutoff_time AS TIMESTAMP_NTZ) AS cutoff_time
    FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.integration_etl_cutoff') AS c
    INNER JOIN IDENTIFIER(:catalog || '.' || :gold_schema || '.integration_lineage') AS l
        ON c.table_name = l.table_name
       AND CAST(c.cutoff_time AS TIMESTAMP_NTZ) = CAST(l.source_system_cutoff_time AS TIMESTAMP_NTZ)
    WHERE c.table_name = 'Sale' AND l.was_successful
    QUALIFY ROW_NUMBER() OVER (ORDER BY l.lineage_key DESC) = 1
),
stock_item_versions AS (
    SELECT StockItemID, IsChillerStock, ValidFrom, ValidTo
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.stockitems')
    UNION ALL
    SELECT StockItemID, IsChillerStock, ValidFrom, ValidTo
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.stockitems_archive')
),
customer_versions AS (
    SELECT CustomerID, DeliveryCityID, ValidFrom, ValidTo
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.customers')
    UNION ALL
    SELECT CustomerID, DeliveryCityID, ValidFrom, ValidTo
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.customers_archive')
),
package_type_versions AS (
    SELECT PackageTypeID, PackageTypeName, ValidFrom, ValidTo
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.packagetypes')
    UNION ALL
    SELECT PackageTypeID, PackageTypeName, ValidFrom, ValidTo
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.packagetypes_archive')
),
invoice_lines AS (
    SELECT i.InvoiceID, il.InvoiceLineID, i.InvoiceDate, i.ConfirmedDeliveryTime,
           i.CustomerID, i.BillToCustomerID, i.SalespersonPersonID,
           il.StockItemID, il.PackageTypeID, il.Description, il.Quantity,
           il.UnitPrice, il.TaxRate, il.ExtendedPrice, il.TaxAmount, il.LineProfit,
           GREATEST(i.LastEditedWhen, il.LastEditedWhen) AS last_modified
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.invoices') AS i
    INNER JOIN IDENTIFIER(:catalog || '.' || :bronze_schema || '.invoicelines') AS il
        ON i.InvoiceID = il.InvoiceID
),
staged AS (
    SELECT il.*, c.DeliveryCityID, pt.PackageTypeName, si.IsChillerStock, r.lineage_key
    FROM invoice_lines AS il
    CROSS JOIN sale_run AS r
    INNER JOIN stock_item_versions AS si
        ON si.StockItemID = il.StockItemID
       AND si.ValidFrom <= r.cutoff_time AND r.cutoff_time < si.ValidTo
    INNER JOIN package_type_versions AS pt
        ON pt.PackageTypeID = il.PackageTypeID
       AND pt.ValidFrom <= r.cutoff_time AND r.cutoff_time < pt.ValidTo
    INNER JOIN customer_versions AS c
        ON c.CustomerID = il.CustomerID
       AND c.ValidFrom <= r.cutoff_time AND r.cutoff_time < c.ValidTo
    INNER JOIN customer_versions AS bt
        ON bt.CustomerID = il.BillToCustomerID
       AND bt.ValidFrom <= r.cutoff_time AND r.cutoff_time < bt.ValidTo
    WHERE il.last_modified > CAST('2012-12-31' AS TIMESTAMP_NTZ)
      AND il.last_modified <= r.cutoff_time
),
city_lookup AS (
    SELECT s.InvoiceLineID, d.city_key
    FROM staged AS s
    LEFT JOIN IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_city') AS d
        ON d.wwi_city_id = s.DeliveryCityID
       AND s.last_modified > CAST(d.valid_from AS TIMESTAMP_NTZ)
       AND s.last_modified <= CAST(d.valid_to AS TIMESTAMP_NTZ)
    QUALIFY ROW_NUMBER() OVER (PARTITION BY s.InvoiceLineID ORDER BY d.valid_from, d.city_key) = 1
),
customer_lookup AS (
    SELECT s.InvoiceLineID, d.customer_key
    FROM staged AS s
    LEFT JOIN IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_customer') AS d
        ON d.wwi_customer_id = s.CustomerID
       AND s.last_modified > CAST(d.valid_from AS TIMESTAMP_NTZ)
       AND s.last_modified <= CAST(d.valid_to AS TIMESTAMP_NTZ)
    QUALIFY ROW_NUMBER() OVER (PARTITION BY s.InvoiceLineID ORDER BY d.valid_from, d.customer_key) = 1
),
bill_to_customer_lookup AS (
    SELECT s.InvoiceLineID, d.customer_key
    FROM staged AS s
    LEFT JOIN IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_customer') AS d
        ON d.wwi_customer_id = s.BillToCustomerID
       AND s.last_modified > CAST(d.valid_from AS TIMESTAMP_NTZ)
       AND s.last_modified <= CAST(d.valid_to AS TIMESTAMP_NTZ)
    QUALIFY ROW_NUMBER() OVER (PARTITION BY s.InvoiceLineID ORDER BY d.valid_from, d.customer_key) = 1
),
stock_item_lookup AS (
    SELECT s.InvoiceLineID, d.stock_item_key
    FROM staged AS s
    LEFT JOIN IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_stock_item') AS d
        ON d.wwi_stock_item_id = s.StockItemID
       AND s.last_modified > CAST(d.valid_from AS TIMESTAMP_NTZ)
       AND s.last_modified <= CAST(d.valid_to AS TIMESTAMP_NTZ)
    QUALIFY ROW_NUMBER() OVER (PARTITION BY s.InvoiceLineID ORDER BY d.valid_from, d.stock_item_key) = 1
),
salesperson_lookup AS (
    SELECT s.InvoiceLineID, d.employee_key
    FROM staged AS s
    LEFT JOIN IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_employee') AS d
        ON d.wwi_employee_id = s.SalespersonPersonID
       AND s.last_modified > CAST(d.valid_from AS TIMESTAMP_NTZ)
       AND s.last_modified <= CAST(d.valid_to AS TIMESTAMP_NTZ)
    QUALIFY ROW_NUMBER() OVER (PARTITION BY s.InvoiceLineID ORDER BY d.valid_from, d.employee_key) = 1
)
SELECT
    CAST(ROW_NUMBER() OVER (ORDER BY s.InvoiceID, s.InvoiceLineID) AS BIGINT) AS sale_key,
    CAST(COALESCE(city.city_key, 0) AS INT) AS city_key,
    CAST(COALESCE(customer.customer_key, 0) AS INT) AS customer_key,
    CAST(COALESCE(bill_to.customer_key, 0) AS INT) AS bill_to_customer_key,
    CAST(COALESCE(stock_item.stock_item_key, 0) AS INT) AS stock_item_key,
    CAST(invoice_date.date AS DATE) AS invoice_date_key,
    CAST(s.ConfirmedDeliveryTime AS DATE) AS delivery_date_key,
    CAST(COALESCE(salesperson.employee_key, 0) AS INT) AS salesperson_key,
    CAST(s.InvoiceID AS INT) AS wwi_invoice_id,
    CAST(s.Description AS STRING) AS description,
    CAST(s.PackageTypeName AS STRING) AS package,
    CAST(s.Quantity AS INT) AS quantity,
    CAST(s.UnitPrice AS DECIMAL(18, 2)) AS unit_price,
    CAST(s.TaxRate AS DECIMAL(18, 3)) AS tax_rate,
    CAST(s.ExtendedPrice - s.TaxAmount AS DECIMAL(18, 2)) AS total_excluding_tax,
    CAST(s.TaxAmount AS DECIMAL(18, 2)) AS tax_amount,
    CAST(s.LineProfit AS DECIMAL(18, 2)) AS profit,
    CAST(s.ExtendedPrice AS DECIMAL(18, 2)) AS total_including_tax,
    CAST(CASE WHEN NOT s.IsChillerStock THEN s.Quantity ELSE 0 END AS INT) AS total_dry_items,
    CAST(CASE WHEN s.IsChillerStock THEN s.Quantity ELSE 0 END AS INT) AS total_chiller_items,
    CAST(s.lineage_key AS INT) AS lineage_key
FROM staged AS s
INNER JOIN IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_date') AS invoice_date
    ON invoice_date.date = CAST(s.InvoiceDate AS DATE)
LEFT JOIN city_lookup AS city ON city.InvoiceLineID = s.InvoiceLineID
LEFT JOIN customer_lookup AS customer ON customer.InvoiceLineID = s.InvoiceLineID
LEFT JOIN bill_to_customer_lookup AS bill_to ON bill_to.InvoiceLineID = s.InvoiceLineID
LEFT JOIN stock_item_lookup AS stock_item ON stock_item.InvoiceLineID = s.InvoiceLineID
LEFT JOIN salesperson_lookup AS salesperson ON salesperson.InvoiceLineID = s.InvoiceLineID;
