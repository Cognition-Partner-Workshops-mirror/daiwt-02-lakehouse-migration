CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_payment_method') AS
WITH payment_method_history AS (
    SELECT PaymentMethodID, PaymentMethodName, ValidFrom, ValidTo, 0 AS source_order
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.paymentmethods_archive')
    WHERE _drop = :drop
    UNION ALL
    SELECT PaymentMethodID, PaymentMethodName, ValidFrom, ValidTo, 1 AS source_order
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.paymentmethods')
    WHERE _drop = :drop
),
versions AS (
    SELECT
        PaymentMethodID,
        PaymentMethodName,
        ValidFrom,
        LEAD(ValidFrom) OVER (PARTITION BY PaymentMethodID ORDER BY ValidFrom) AS next_valid_from,
        ROW_NUMBER() OVER (ORDER BY ValidFrom, source_order, PaymentMethodID) AS payment_method_key
    FROM payment_method_history
    WHERE ValidFrom < ValidTo
)
SELECT
    CAST(payment_method_key AS INT) AS payment_method_key,
    CAST(PaymentMethodID AS INT) AS wwi_payment_method_id,
    CAST(PaymentMethodName AS STRING) AS payment_method,
    CAST(ValidFrom AS TIMESTAMP_NTZ) AS valid_from,
    COALESCE(
        CAST(next_valid_from AS TIMESTAMP_NTZ),
        CAST('9999-12-31 23:59:59.999999' AS TIMESTAMP_NTZ)
    ) AS valid_to,
    CAST(4 AS INT) AS lineage_key
FROM versions
UNION ALL
SELECT
    CAST(0 AS INT),
    CAST(0 AS INT),
    CAST('Unknown' AS STRING),
    CAST('2013-01-01 00:00:00' AS TIMESTAMP_NTZ),
    CAST('9999-12-31 23:59:59.999999' AS TIMESTAMP_NTZ),
    CAST(0 AS INT);
