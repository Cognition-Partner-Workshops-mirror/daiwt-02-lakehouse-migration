CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_transaction_type') AS
WITH load_windows AS (
    SELECT
        l.lineage_key,
        COALESCE(
            LAG(l.source_system_cutoff_time) OVER (ORDER BY l.source_system_cutoff_time, l.lineage_key),
            CAST('2012-12-31 00:00:00' AS TIMESTAMP_NTZ)
        ) AS last_cutoff,
        l.source_system_cutoff_time AS new_cutoff
    FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.integration_lineage') AS l
    INNER JOIN IDENTIFIER(:catalog || '.' || :gold_schema || '.integration_etl_cutoff') AS c
        ON l.table_name = c.table_name
        AND l.source_system_cutoff_time <= c.cutoff_time
    WHERE l.table_name = 'Transaction Type'
        AND l.was_successful = TRUE
        AND l.data_load_completed IS NOT NULL
), source_versions AS (
    SELECT TransactionTypeID, TransactionTypeName, ValidFrom, ValidTo
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.transactiontypes')
    UNION ALL
    SELECT TransactionTypeID, TransactionTypeName, ValidFrom, ValidTo
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.transactiontypes_archive')
), staged AS (
    SELECT
        CAST(v.TransactionTypeID AS INT) AS wwi_transaction_type_id,
        CAST(v.TransactionTypeName AS STRING) AS transaction_type,
        CAST(v.ValidFrom AS TIMESTAMP_NTZ) AS valid_from,
        CAST(w.lineage_key AS INT) AS lineage_key
    FROM source_versions AS v
    INNER JOIN load_windows AS w
        ON v.ValidFrom > w.last_cutoff AND v.ValidFrom <= w.new_cutoff
    WHERE v.ValidFrom < v.ValidTo
)
SELECT
    CAST(ROW_NUMBER() OVER (ORDER BY valid_from, wwi_transaction_type_id) AS INT) AS transaction_type_key,
    wwi_transaction_type_id,
    transaction_type,
    valid_from,
    COALESCE(
        LEAD(valid_from) OVER (PARTITION BY wwi_transaction_type_id ORDER BY valid_from),
        CAST('9999-12-31 23:59:59.999999' AS TIMESTAMP_NTZ)
    ) AS valid_to,
    lineage_key
FROM staged
UNION ALL
SELECT
    CAST(0 AS INT),
    CAST(0 AS INT),
    CAST('Unknown' AS STRING),
    CAST('2013-01-01 00:00:00' AS TIMESTAMP_NTZ),
    CAST('9999-12-31 23:59:59.999999' AS TIMESTAMP_NTZ),
    CAST(0 AS INT);
