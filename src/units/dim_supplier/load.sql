CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_supplier') AS
WITH bounds AS (
    SELECT
        TIMESTAMP_NTZ '2013-01-01 00:00:00' AS initial_load,
        TIMESTAMP_NTZ '9999-12-31 23:59:59.999999' AS end_of_time
),
suppliers AS (
    SELECT SupplierID, SupplierName, SupplierCategoryID, PrimaryContactPersonID,
           SupplierReference, PaymentDays, DeliveryPostalCode, DeliveryCityID, ValidFrom, ValidTo
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.suppliers')
    WHERE _drop = :drop
    UNION ALL
    SELECT SupplierID, SupplierName, SupplierCategoryID, PrimaryContactPersonID,
           SupplierReference, PaymentDays, DeliveryPostalCode, DeliveryCityID, ValidFrom, ValidTo
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.suppliers_archive')
    WHERE _drop = :drop
),
categories AS (
    SELECT SupplierCategoryID, SupplierCategoryName, ValidFrom, ValidTo
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.suppliercategories')
    WHERE _drop = :drop
    UNION ALL
    SELECT SupplierCategoryID, SupplierCategoryName, ValidFrom, ValidTo
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.suppliercategories_archive')
    WHERE _drop = :drop
),
people AS (
    SELECT PersonID, FullName, ValidFrom, ValidTo
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.people')
    WHERE _drop = :drop
    UNION ALL
    SELECT PersonID, FullName, ValidFrom, ValidTo
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.people_archive')
    WHERE _drop = :drop
),
supplier_events AS (
    SELECT s.*, e.ValidFrom AS event_at, 1 AS event_source
    FROM suppliers AS e
    INNER JOIN suppliers AS s ON s.SupplierID = e.SupplierID
        AND s.ValidFrom <= e.ValidFrom AND e.ValidFrom < s.ValidTo

    UNION ALL

    SELECT s.*, e.ValidFrom AS event_at, 2 AS event_source
    FROM categories AS e
    INNER JOIN suppliers AS s ON s.SupplierCategoryID = e.SupplierCategoryID
        AND s.ValidFrom <= e.ValidFrom AND e.ValidFrom < s.ValidTo
    CROSS JOIN bounds AS b
    WHERE e.ValidFrom > b.initial_load
),
versions AS (
    SELECT
        s.SupplierID AS wwi_supplier_id,
        s.SupplierName AS supplier,
        c.SupplierCategoryName AS category,
        p.FullName AS primary_contact,
        s.SupplierReference AS supplier_reference,
        s.PaymentDays AS payment_days,
        s.DeliveryPostalCode AS postal_code,
        s.ValidFrom AS valid_from,
        s.DeliveryCityID AS delivery_city_id,
        s.event_source,
        s.event_at
    FROM supplier_events AS s
    INNER JOIN categories AS c ON s.SupplierCategoryID = c.SupplierCategoryID
        AND c.ValidFrom <= s.event_at AND s.event_at < c.ValidTo
    INNER JOIN people AS p ON s.PrimaryContactPersonID = p.PersonID
        AND p.ValidFrom <= s.event_at AND s.event_at < p.ValidTo
),
version_starts AS (
    SELECT DISTINCT wwi_supplier_id, valid_from
    FROM versions
),
version_windows AS (
    SELECT wwi_supplier_id, valid_from,
           LEAD(valid_from) OVER (PARTITION BY wwi_supplier_id ORDER BY valid_from) AS next_valid_from
    FROM version_starts
)
SELECT
    CAST(ROW_NUMBER() OVER (
        ORDER BY v.valid_from, v.event_source,
                 CASE WHEN v.valid_from = b.initial_load THEN v.delivery_city_id END DESC,
                 CASE WHEN v.valid_from = b.initial_load THEN -v.wwi_supplier_id ELSE v.wwi_supplier_id END,
                 v.event_at
    ) AS INT) AS supplier_key,
    CAST(v.wwi_supplier_id AS INT) AS wwi_supplier_id,
    CAST(v.supplier AS STRING) AS supplier,
    CAST(v.category AS STRING) AS category,
    CAST(v.primary_contact AS STRING) AS primary_contact,
    CAST(v.supplier_reference AS STRING) AS supplier_reference,
    CAST(v.payment_days AS INT) AS payment_days,
    CAST(v.postal_code AS STRING) AS postal_code,
    CAST(v.valid_from AS TIMESTAMP_NTZ) AS valid_from,
    CAST(COALESCE(w.next_valid_from, b.end_of_time) AS TIMESTAMP_NTZ) AS valid_to,
    CAST(6 AS INT) AS lineage_key
FROM versions AS v
INNER JOIN version_windows AS w ON v.wwi_supplier_id = w.wwi_supplier_id AND v.valid_from = w.valid_from
CROSS JOIN bounds AS b

UNION ALL

SELECT
    CAST(0 AS INT) AS supplier_key,
    CAST(0 AS INT) AS wwi_supplier_id,
    CAST('Unknown' AS STRING) AS supplier,
    CAST('N/A' AS STRING) AS category,
    CAST('N/A' AS STRING) AS primary_contact,
    CAST('N/A' AS STRING) AS supplier_reference,
    CAST(0 AS INT) AS payment_days,
    CAST('N/A' AS STRING) AS postal_code,
    b.initial_load AS valid_from,
    b.end_of_time AS valid_to,
    CAST(0 AS INT) AS lineage_key
FROM bounds AS b;
