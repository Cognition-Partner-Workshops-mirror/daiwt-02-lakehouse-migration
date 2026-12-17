CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_payment_method') AS
WITH payment_method_versions AS (
    SELECT PaymentMethodID, PaymentMethodName, ValidFrom, ValidTo, 0 AS source_order
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.paymentmethods_archive')
    WHERE _drop = :drop

    UNION ALL

    SELECT PaymentMethodID, PaymentMethodName, ValidFrom, ValidTo, 1 AS source_order
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.paymentmethods')
    WHERE _drop = :drop
),
sequenced_versions AS (
    SELECT
        PaymentMethodID,
        PaymentMethodName,
        ValidFrom,
        LEAD(ValidFrom) OVER (PARTITION BY PaymentMethodID ORDER BY ValidFrom) AS next_valid_from,
        -- D0 sequence: chronological changes, with archive rows first on ties.
        ROW_NUMBER() OVER (ORDER BY ValidFrom, source_order, PaymentMethodID) AS payment_method_key
    FROM payment_method_versions
    WHERE ValidFrom < ValidTo
)
SELECT
    CAST(payment_method_key AS INT) AS payment_method_key,
    CAST(PaymentMethodID AS INT) AS wwi_payment_method_id,
    CAST(PaymentMethodName AS STRING) AS payment_method,
    -- Render datetime2(7) endpoints, including the exact open-ended sentinel.
    CONCAT(SUBSTRING(CAST(ValidFrom AS STRING), 1, 19), '.',
           RPAD(SUBSTRING(CAST(ValidFrom AS STRING), 21), 7, '0')) AS valid_from,
    CASE WHEN next_valid_from IS NULL THEN '9999-12-31 23:59:59.9999999'
         ELSE CONCAT(SUBSTRING(CAST(next_valid_from AS STRING), 1, 19), '.',
                     RPAD(SUBSTRING(CAST(next_valid_from AS STRING), 21), 7, '0'))
    END AS valid_to,
    CAST(4 AS INT) AS lineage_key
FROM sequenced_versions

UNION ALL

SELECT 0, 0, 'Unknown', '2013-01-01 00:00:00.0000000', '9999-12-31 23:59:59.9999999', 0;
