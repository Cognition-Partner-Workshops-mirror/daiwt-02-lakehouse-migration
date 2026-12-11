MERGE INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.integration_lineage') AS lineage
USING (
    SELECT
        allocation.next_key AS lineage_key,
        cutoff.table_name,
        CAST(:new_cutoff AS TIMESTAMP_NTZ) AS source_system_cutoff_time
    FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.integration_etl_cutoff') AS cutoff
    CROSS JOIN (
        SELECT COALESCE(MAX(lineage_key), 0) + 1 AS next_key
        FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.integration_lineage')
    ) AS allocation
    WHERE cutoff.table_name = :table_name
      AND cutoff.table_name <> 'Date'
      AND cutoff.cutoff_time < CAST(:new_cutoff AS TIMESTAMP_NTZ)
      AND CAST(:data_load_started AS TIMESTAMP_NTZ) IS NOT NULL
) AS attempt
ON lineage.table_name = attempt.table_name
   AND lineage.source_system_cutoff_time = attempt.source_system_cutoff_time
WHEN NOT MATCHED THEN INSERT (
    lineage_key, table_name, source_system_cutoff_time,
    data_load_started, data_load_completed, was_successful
) VALUES (
    attempt.lineage_key, attempt.table_name, attempt.source_system_cutoff_time,
    CAST(:data_load_started AS TIMESTAMP_NTZ), NULL, FALSE
);

SELECT lineage.lineage_key, cutoff.cutoff_time AS last_cutoff, lineage.was_successful
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.integration_lineage') AS lineage
JOIN IDENTIFIER(:catalog || '.' || :gold_schema || '.integration_etl_cutoff') AS cutoff
  ON cutoff.table_name = lineage.table_name
WHERE lineage.table_name = :table_name
  AND lineage.source_system_cutoff_time = CAST(:new_cutoff AS TIMESTAMP_NTZ)
  AND cutoff.cutoff_time <= lineage.source_system_cutoff_time;
