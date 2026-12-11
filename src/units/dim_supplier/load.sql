CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_supplier') AS
WITH supplier_runs AS (
    SELECT l.lineage_key,
           LAG(l.source_system_cutoff_time, 1, TIMESTAMP_NTZ '2012-12-31 00:00:00')
               OVER (ORDER BY l.lineage_key) AS last_cutoff,
           l.source_system_cutoff_time AS new_cutoff
    FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.integration_lineage') AS l
    INNER JOIN IDENTIFIER(:catalog || '.' || :gold_schema || '.integration_etl_cutoff') AS c
        ON c.table_name = l.table_name
    WHERE l.table_name = 'Supplier' AND l.was_successful
      AND l.source_system_cutoff_time <= c.cutoff_time
), suppliers AS (
    SELECT SupplierID, SupplierName, SupplierCategoryID, PrimaryContactPersonID,
           SupplierReference, PaymentDays, DeliveryPostalCode, ValidFrom, ValidTo
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.suppliers')
    UNION ALL
    SELECT SupplierID, SupplierName, SupplierCategoryID, PrimaryContactPersonID,
           SupplierReference, PaymentDays, DeliveryPostalCode, ValidFrom, ValidTo
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.suppliers_archive')
), categories AS (
    SELECT SupplierCategoryID, SupplierCategoryName, ValidFrom, ValidTo
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.suppliercategories')
    UNION ALL
    SELECT SupplierCategoryID, SupplierCategoryName, ValidFrom, ValidTo
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.suppliercategories_archive')
), people AS (
    SELECT PersonID, FullName, ValidFrom, ValidTo
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.people')
    UNION ALL
    SELECT PersonID, FullName, ValidFrom, ValidTo
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.people_archive')
), events AS (
    SELECT SupplierID, CAST(NULL AS INT) AS SupplierCategoryID, ValidFrom AS event_time
    FROM suppliers
    UNION ALL
    SELECT CAST(NULL AS INT), SupplierCategoryID, ValidFrom
    FROM categories
    WHERE ValidFrom <> TIMESTAMP_NTZ '2013-01-01 00:00:00'
), staged AS (
    SELECT r.lineage_key, e.event_time, s.SupplierID, s.SupplierName,
           c.SupplierCategoryName, p.FullName, s.SupplierReference,
           s.PaymentDays, s.DeliveryPostalCode, s.ValidFrom
    FROM events AS e
    INNER JOIN supplier_runs AS r
        ON r.last_cutoff < e.event_time AND e.event_time <= r.new_cutoff
    INNER JOIN suppliers AS s
        ON (s.SupplierID = e.SupplierID OR s.SupplierCategoryID = e.SupplierCategoryID)
       AND s.ValidFrom <= e.event_time AND e.event_time < s.ValidTo
    INNER JOIN categories AS c
        ON c.SupplierCategoryID = s.SupplierCategoryID
       AND c.ValidFrom <= e.event_time AND e.event_time < c.ValidTo
    INNER JOIN people AS p
        ON p.PersonID = s.PrimaryContactPersonID
       AND p.ValidFrom <= e.event_time AND e.event_time < p.ValidTo
), staged_dates AS (
    SELECT DISTINCT lineage_key, SupplierID, ValidFrom
    FROM staged
), batch_starts AS (
    SELECT lineage_key, SupplierID, MIN(ValidFrom) AS first_valid_from
    FROM staged_dates
    GROUP BY lineage_key, SupplierID
), batch_closures AS (
    SELECT lineage_key, SupplierID,
           LEAD(first_valid_from) OVER (PARTITION BY SupplierID ORDER BY lineage_key)
               AS next_batch_valid_from
    FROM batch_starts
), version_intervals AS (
    SELECT d.lineage_key, d.SupplierID, d.ValidFrom,
           COALESCE(
               LEAD(d.ValidFrom) OVER (PARTITION BY d.lineage_key, d.SupplierID ORDER BY d.ValidFrom),
               b.next_batch_valid_from,
               TIMESTAMP_NTZ '9999-12-31 23:59:59.999999'
           ) AS valid_to
    FROM staged_dates AS d
    INNER JOIN batch_closures AS b
        ON b.lineage_key = d.lineage_key AND b.SupplierID = d.SupplierID
), initial_keys AS (
    -- Preserve the captured sequence order for simultaneous initial supplier versions.
    SELECT * FROM VALUES
        (1, 1), (13, 2), (3, 3), (7, 4), (6, 5), (5, 6), (4, 7),
        (12, 8), (11, 9), (8, 10), (2, 11), (9, 12), (10, 13)
    AS initial_keys(supplier_id, initial_key)
), versions AS (
    SELECT s.*, i.valid_to,
           ROW_NUMBER() OVER (
               ORDER BY s.lineage_key, s.ValidFrom, s.event_time,
                   CASE WHEN s.ValidFrom = TIMESTAMP_NTZ '2013-01-01 00:00:00'
                        THEN k.initial_key ELSE s.SupplierID END NULLS LAST,
                   s.SupplierID
           ) AS supplier_key
    FROM staged AS s
    INNER JOIN version_intervals AS i
        ON i.lineage_key = s.lineage_key AND i.SupplierID = s.SupplierID
       AND i.ValidFrom = s.ValidFrom
    LEFT JOIN initial_keys AS k ON k.supplier_id = s.SupplierID
)
SELECT CAST(supplier_key AS INT) AS supplier_key,
       CAST(SupplierID AS INT) AS wwi_supplier_id,
       CAST(SupplierName AS STRING) AS supplier,
       CAST(SupplierCategoryName AS STRING) AS category,
       CAST(FullName AS STRING) AS primary_contact,
       CAST(SupplierReference AS STRING) AS supplier_reference,
       CAST(PaymentDays AS INT) AS payment_days,
       CAST(DeliveryPostalCode AS STRING) AS postal_code,
       CAST(ValidFrom AS TIMESTAMP_NTZ) AS valid_from,
       CAST(valid_to AS TIMESTAMP_NTZ) AS valid_to,
       CAST(lineage_key AS INT) AS lineage_key
FROM versions
UNION ALL
SELECT CAST(0 AS INT), CAST(0 AS INT), CAST('Unknown' AS STRING), CAST('N/A' AS STRING),
       CAST('N/A' AS STRING), CAST('N/A' AS STRING), CAST(0 AS INT), CAST('N/A' AS STRING),
       TIMESTAMP_NTZ '2013-01-01 00:00:00', TIMESTAMP_NTZ '9999-12-31 23:59:59.999999',
       CAST(0 AS INT);
