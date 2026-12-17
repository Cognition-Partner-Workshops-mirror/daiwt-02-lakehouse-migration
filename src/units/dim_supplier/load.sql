CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_supplier') AS
WITH suppliers_history AS (
    SELECT
        SupplierID,
        SupplierName,
        SupplierCategoryID,
        PrimaryContactPersonID,
        SupplierReference,
        PaymentDays,
        DeliveryPostalCode,
        DeliveryCityID,
        ValidFrom,
        ValidTo,
        1 AS is_archive
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.suppliers_archive')
    WHERE _drop = :drop
    UNION ALL
    SELECT
        SupplierID,
        SupplierName,
        SupplierCategoryID,
        PrimaryContactPersonID,
        SupplierReference,
        PaymentDays,
        DeliveryPostalCode,
        DeliveryCityID,
        ValidFrom,
        ValidTo,
        0 AS is_archive
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.suppliers')
    WHERE _drop = :drop
),
supplier_categories_history AS (
    SELECT
        SupplierCategoryID,
        SupplierCategoryName,
        ValidFrom,
        ValidTo
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.suppliercategories_archive')
    WHERE _drop = :drop
    UNION ALL
    SELECT
        SupplierCategoryID,
        SupplierCategoryName,
        ValidFrom,
        ValidTo
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.suppliercategories')
    WHERE _drop = :drop
),
people_history AS (
    SELECT
        PersonID,
        FullName,
        ValidFrom,
        ValidTo
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.people_archive')
    WHERE _drop = :drop
    UNION ALL
    SELECT
        PersonID,
        FullName,
        ValidFrom,
        ValidTo
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.people')
    WHERE _drop = :drop
),
initial_load_date AS (
    SELECT MIN(ValidFrom) AS min_valid_from
    FROM supplier_categories_history
),
supplier_changes AS (
    SELECT
        s.SupplierID AS wwi_supplier_id,
        s.SupplierName AS supplier,
        sc.SupplierCategoryName AS category,
        p.FullName AS primary_contact,
        s.SupplierReference AS supplier_reference,
        s.PaymentDays AS payment_days,
        s.DeliveryPostalCode AS postal_code,
        s.ValidFrom AS valid_from,
        s.DeliveryCityID AS delivery_city_id,
        s.is_archive AS is_archive,
        1 AS change_source
    FROM suppliers_history AS s
    INNER JOIN supplier_categories_history AS sc
        ON s.SupplierCategoryID = sc.SupplierCategoryID
        AND sc.ValidFrom <= s.ValidFrom
        AND sc.ValidTo > s.ValidFrom
    INNER JOIN people_history AS p
        ON s.PrimaryContactPersonID = p.PersonID
        AND p.ValidFrom <= s.ValidFrom
        AND p.ValidTo > s.ValidFrom

    UNION ALL

    SELECT
        s.SupplierID AS wwi_supplier_id,
        s.SupplierName AS supplier,
        sc.SupplierCategoryName AS category,
        p.FullName AS primary_contact,
        s.SupplierReference AS supplier_reference,
        s.PaymentDays AS payment_days,
        s.DeliveryPostalCode AS postal_code,
        s.ValidFrom AS valid_from,
        s.DeliveryCityID AS delivery_city_id,
        s.is_archive AS is_archive,
        2 AS change_source
    FROM supplier_categories_history AS sc_chg
    CROSS JOIN initial_load_date AS init
    INNER JOIN suppliers_history AS s
        ON s.SupplierCategoryID = sc_chg.SupplierCategoryID
        AND s.ValidFrom <= sc_chg.ValidFrom
        AND s.ValidTo > sc_chg.ValidFrom
    INNER JOIN supplier_categories_history AS sc
        ON sc.SupplierCategoryID = sc_chg.SupplierCategoryID
        AND sc.ValidFrom <= sc_chg.ValidFrom
        AND sc.ValidTo > sc_chg.ValidFrom
    INNER JOIN people_history AS p
        ON s.PrimaryContactPersonID = p.PersonID
        AND p.ValidFrom <= sc_chg.ValidFrom
        AND p.ValidTo > sc_chg.ValidFrom
    WHERE sc_chg.ValidFrom <> init.min_valid_from
),
distinct_valid_from AS (
    SELECT DISTINCT
        wwi_supplier_id,
        valid_from
    FROM supplier_changes
),
valid_to_windows AS (
    SELECT
        wwi_supplier_id,
        valid_from,
        COALESCE(
            LEAD(valid_from) OVER (
                PARTITION BY wwi_supplier_id
                ORDER BY valid_from ASC
            ),
            TIMESTAMP_NTZ '9999-12-31 23:59:59.999999'
        ) AS valid_to
    FROM distinct_valid_from
),
staged_suppliers AS (
    SELECT
        CAST(
            ROW_NUMBER() OVER (
                ORDER BY
                    c.valid_from ASC,
                    c.change_source ASC,
                    CASE WHEN c.is_archive = 1 THEN -c.delivery_city_id ELSE c.wwi_supplier_id END ASC,
                    CASE WHEN c.is_archive = 1 THEN -c.wwi_supplier_id ELSE c.wwi_supplier_id END ASC,
                    c.category ASC
            ) AS INT
        ) AS supplier_key,
        CAST(c.wwi_supplier_id AS INT) AS wwi_supplier_id,
        CAST(c.supplier AS STRING) AS supplier,
        CAST(c.category AS STRING) AS category,
        CAST(c.primary_contact AS STRING) AS primary_contact,
        CAST(c.supplier_reference AS STRING) AS supplier_reference,
        CAST(c.payment_days AS INT) AS payment_days,
        CAST(c.postal_code AS STRING) AS postal_code,
        CAST(c.valid_from AS TIMESTAMP_NTZ) AS valid_from,
        CAST(w.valid_to AS TIMESTAMP_NTZ) AS valid_to,
        CAST(6 AS INT) AS lineage_key
    FROM supplier_changes AS c
    INNER JOIN valid_to_windows AS w
        ON c.wwi_supplier_id = w.wwi_supplier_id
        AND c.valid_from = w.valid_from
)
SELECT
    CAST(0 AS INT) AS supplier_key,
    CAST(0 AS INT) AS wwi_supplier_id,
    CAST('Unknown' AS STRING) AS supplier,
    CAST('N/A' AS STRING) AS category,
    CAST('N/A' AS STRING) AS primary_contact,
    CAST('N/A' AS STRING) AS supplier_reference,
    CAST(0 AS INT) AS payment_days,
    CAST('N/A' AS STRING) AS postal_code,
    CAST(TIMESTAMP_NTZ '2013-01-01 00:00:00' AS TIMESTAMP_NTZ) AS valid_from,
    CAST(TIMESTAMP_NTZ '9999-12-31 23:59:59.999999' AS TIMESTAMP_NTZ) AS valid_to,
    CAST(0 AS INT) AS lineage_key

UNION ALL

SELECT
    supplier_key,
    wwi_supplier_id,
    supplier,
    category,
    primary_contact,
    supplier_reference,
    payment_days,
    postal_code,
    valid_from,
    valid_to,
    lineage_key
FROM staged_suppliers;
