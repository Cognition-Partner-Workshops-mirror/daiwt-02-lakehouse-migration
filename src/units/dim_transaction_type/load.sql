CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_transaction_type') AS
WITH baseline AS (
    SELECT
        CAST('2012-12-31 00:00:00' AS TIMESTAMP) AS initial_cutoff,
        CAST('2016-06-06 12:31:17' AS TIMESTAMP) AS source_cutoff,
        '9999-12-31 23:59:59.9999999' AS end_of_time,
        CAST(7 AS INT) AS lineage_key
),
source_history AS (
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
    CROSS JOIN baseline
    WHERE ValidFrom > initial_cutoff
      AND ValidFrom <= source_cutoff
      AND ValidFrom < ValidTo
)
SELECT
    CAST(ROW_NUMBER() OVER (ORDER BY ValidFrom, TransactionTypeID) AS INT) AS transaction_type_key,
    CAST(TransactionTypeID AS INT) AS wwi_transaction_type_id,
    CAST(TransactionTypeName AS STRING) AS transaction_type,
    CONCAT(DATE_FORMAT(ValidFrom, 'yyyy-MM-dd HH:mm:ss.SSSSSS'), '0') AS valid_from,
    COALESCE(CONCAT(DATE_FORMAT(next_valid_from, 'yyyy-MM-dd HH:mm:ss.SSSSSS'), '0'), end_of_time) AS valid_to,
    lineage_key
FROM versions
CROSS JOIN baseline
UNION ALL
SELECT
    CAST(0 AS INT),
    CAST(0 AS INT),
    CAST('Unknown' AS STRING),
    CAST('2013-01-01 00:00:00.0000000' AS STRING),
    end_of_time,
    CAST(0 AS INT)
FROM baseline;
