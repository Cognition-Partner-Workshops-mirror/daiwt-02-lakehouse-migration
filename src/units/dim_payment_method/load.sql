CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_payment_method') AS
WITH load_windows AS (
    SELECT
        lineage_key,
        COALESCE(
            LAG(source_system_cutoff_time) OVER (ORDER BY lineage_key),
            TIMESTAMP_NTZ '2012-12-31 00:00:00'
        ) AS last_cutoff,
        source_system_cutoff_time AS new_cutoff
    FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.integration_lineage')
    WHERE table_name = 'Payment Method' AND was_successful AND data_load_completed IS NOT NULL
), versions AS (
    SELECT PaymentMethodID, PaymentMethodName, ValidFrom, 0 AS source_order
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.paymentmethods_archive')
    WHERE ValidFrom < ValidTo
    UNION ALL
    SELECT PaymentMethodID, PaymentMethodName, ValidFrom, 1 AS source_order
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.paymentmethods')
    WHERE ValidFrom < ValidTo
), staged AS (
    SELECT v.PaymentMethodID, v.PaymentMethodName, v.ValidFrom, v.source_order, w.lineage_key
    FROM versions AS v
    JOIN load_windows AS w ON v.ValidFrom > w.last_cutoff AND v.ValidFrom <= w.new_cutoff
)
SELECT
    CAST(ROW_NUMBER() OVER (ORDER BY lineage_key, ValidFrom, source_order, PaymentMethodID) AS INT) AS payment_method_key,
    CAST(PaymentMethodID AS INT) AS wwi_payment_method_id,
    CAST(PaymentMethodName AS STRING) AS payment_method,
    CAST(ValidFrom AS TIMESTAMP_NTZ) AS valid_from,
    CAST(COALESCE(
        LEAD(ValidFrom) OVER (PARTITION BY PaymentMethodID ORDER BY ValidFrom),
        TIMESTAMP_NTZ '9999-12-31 23:59:59.999999'
    ) AS TIMESTAMP_NTZ) AS valid_to,
    CAST(lineage_key AS INT) AS lineage_key
FROM staged
UNION ALL
SELECT
    CAST(0 AS INT) AS payment_method_key,
    CAST(0 AS INT) AS wwi_payment_method_id,
    CAST('Unknown' AS STRING) AS payment_method,
    TIMESTAMP_NTZ '2013-01-01 00:00:00' AS valid_from,
    TIMESTAMP_NTZ '9999-12-31 23:59:59.999999' AS valid_to,
    CAST(0 AS INT) AS lineage_key;
