CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_sale') AS
WITH staged AS (
    SELECT i.InvoiceID, il.InvoiceLineID, i.InvoiceDate, i.ConfirmedDeliveryTime,
           il.Description, pt.PackageTypeName, il.Quantity, il.UnitPrice, il.TaxRate,
           il.ExtendedPrice, il.TaxAmount, il.LineProfit, si.IsChillerStock,
           c.DeliveryCityID, i.CustomerID, i.BillToCustomerID, il.StockItemID,
           i.SalespersonPersonID,
           CASE WHEN il.LastEditedWhen > i.LastEditedWhen THEN il.LastEditedWhen ELSE i.LastEditedWhen END AS last_modified
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.invoices') AS i
    INNER JOIN IDENTIFIER(:catalog || '.' || :bronze_schema || '.invoicelines') AS il
        ON i.InvoiceID = il.InvoiceID
    INNER JOIN IDENTIFIER(:catalog || '.' || :bronze_schema || '.stockitems') AS si
        ON il.StockItemID = si.StockItemID
    INNER JOIN IDENTIFIER(:catalog || '.' || :bronze_schema || '.packagetypes') AS pt
        ON il.PackageTypeID = pt.PackageTypeID
    INNER JOIN IDENTIFIER(:catalog || '.' || :bronze_schema || '.customers') AS c
        ON i.CustomerID = c.CustomerID
    INNER JOIN IDENTIFIER(:catalog || '.' || :bronze_schema || '.customers') AS bt
        ON i.BillToCustomerID = bt.CustomerID
),
city_lookup AS (
    SELECT s.InvoiceLineID, d.city_key
    FROM staged AS s
    INNER JOIN IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_city') AS d
        ON d.wwi_city_id = s.DeliveryCityID
       AND s.last_modified > d.valid_from
       AND s.last_modified <= d.valid_to
    QUALIFY ROW_NUMBER() OVER (PARTITION BY s.InvoiceLineID ORDER BY d.valid_from, d.city_key) = 1
),
customer_lookup AS (
    SELECT s.InvoiceLineID, d.customer_key
    FROM staged AS s
    INNER JOIN IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_customer') AS d
        ON d.wwi_customer_id = s.CustomerID
       AND s.last_modified > d.valid_from
       AND s.last_modified <= d.valid_to
    QUALIFY ROW_NUMBER() OVER (PARTITION BY s.InvoiceLineID ORDER BY d.valid_from, d.customer_key) = 1
),
bill_to_customer_lookup AS (
    SELECT s.InvoiceLineID, d.customer_key
    FROM staged AS s
    INNER JOIN IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_customer') AS d
        ON d.wwi_customer_id = s.BillToCustomerID
       AND s.last_modified > d.valid_from
       AND s.last_modified <= d.valid_to
    QUALIFY ROW_NUMBER() OVER (PARTITION BY s.InvoiceLineID ORDER BY d.valid_from, d.customer_key) = 1
),
stock_item_lookup AS (
    SELECT s.InvoiceLineID, d.stock_item_key
    FROM staged AS s
    INNER JOIN IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_stock_item') AS d
        ON d.wwi_stock_item_id = s.StockItemID
       AND s.last_modified > d.valid_from
       AND s.last_modified <= d.valid_to
    QUALIFY ROW_NUMBER() OVER (PARTITION BY s.InvoiceLineID ORDER BY d.valid_from, d.stock_item_key) = 1
),
salesperson_lookup AS (
    SELECT s.InvoiceLineID, d.employee_key
    FROM staged AS s
    INNER JOIN IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_employee') AS d
        ON d.wwi_employee_id = s.SalespersonPersonID
       AND s.last_modified > d.valid_from
       AND s.last_modified <= d.valid_to
    QUALIFY ROW_NUMBER() OVER (PARTITION BY s.InvoiceLineID ORDER BY d.valid_from, d.employee_key) = 1
)
SELECT
    CAST(ROW_NUMBER() OVER (ORDER BY s.InvoiceID, s.InvoiceLineID) AS BIGINT) AS sale_key,
    CAST(COALESCE(city.city_key, 0) AS INT) AS city_key,
    CAST(COALESCE(customer.customer_key, 0) AS INT) AS customer_key,
    CAST(COALESCE(bill_to.customer_key, 0) AS INT) AS bill_to_customer_key,
    CAST(COALESCE(stock_item.stock_item_key, 0) AS INT) AS stock_item_key,
    CAST(s.InvoiceDate AS DATE) AS invoice_date_key,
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
    CAST(11 AS INT) AS lineage_key
FROM staged AS s
LEFT JOIN city_lookup AS city ON city.InvoiceLineID = s.InvoiceLineID
LEFT JOIN customer_lookup AS customer ON customer.InvoiceLineID = s.InvoiceLineID
LEFT JOIN bill_to_customer_lookup AS bill_to ON bill_to.InvoiceLineID = s.InvoiceLineID
LEFT JOIN stock_item_lookup AS stock_item ON stock_item.InvoiceLineID = s.InvoiceLineID
LEFT JOIN salesperson_lookup AS salesperson ON salesperson.InvoiceLineID = s.InvoiceLineID;
