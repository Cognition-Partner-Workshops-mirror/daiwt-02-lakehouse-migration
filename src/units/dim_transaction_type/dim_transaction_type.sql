CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_transaction_type') AS
WITH source_history AS (
    SELECT TransactionTypeID, TransactionTypeName, ValidFrom, ValidTo
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.transactiontypes')
    WHERE _drop = :drop

    UNION ALL

    SELECT TransactionTypeID, TransactionTypeName, ValidFrom, ValidTo
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.transactiontypes_archive')
    WHERE _drop = :drop
),
versions AS (
    SELECT
        TransactionTypeID,
        TransactionTypeName,
        ValidFrom,
        LEAD(ValidFrom) OVER (PARTITION BY TransactionTypeID ORDER BY ValidFrom) AS next_valid_from
    FROM source_history
    WHERE ValidFrom < ValidTo
)
SELECT
    CAST(ROW_NUMBER() OVER (ORDER BY ValidFrom, TransactionTypeID) AS INT) AS transaction_type_key,
    CAST(TransactionTypeID AS INT) AS wwi_transaction_type_id,
    CAST(TransactionTypeName AS STRING) AS transaction_type,
    CAST(ValidFrom AS TIMESTAMP_NTZ) AS valid_from,
    COALESCE(CAST(next_valid_from AS TIMESTAMP_NTZ), CAST('9999-12-31 23:59:59.999999' AS TIMESTAMP_NTZ)) AS valid_to,
    CAST(7 AS INT) AS lineage_key
FROM versions

UNION ALL

SELECT
    CAST(0 AS INT),
    CAST(0 AS INT),
    CAST('Unknown' AS STRING),
    CAST('2013-01-01 00:00:00' AS TIMESTAMP_NTZ),
    CAST('9999-12-31 23:59:59.999999' AS TIMESTAMP_NTZ),
    CAST(0 AS INT);
