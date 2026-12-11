UPDATE IDENTIFIER(:catalog || '.' || :gold_schema || '.integration_lineage')
SET data_load_completed = CAST(:data_load_completed AS TIMESTAMP_NTZ),
    was_successful = TRUE
WHERE lineage_key = CAST(:lineage_key AS INT)
  AND was_successful = FALSE
  AND data_load_completed IS NULL
  AND CAST(:data_load_completed AS TIMESTAMP_NTZ) >= data_load_started;

MERGE INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.integration_etl_cutoff') AS cutoff
USING (
    SELECT table_name, source_system_cutoff_time
    FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.integration_lineage')
    WHERE lineage_key = CAST(:lineage_key AS INT)
      AND was_successful = TRUE
      AND data_load_completed IS NOT NULL
) AS completed
ON cutoff.table_name = completed.table_name
   AND cutoff.table_name <> 'Date'
WHEN MATCHED AND cutoff.cutoff_time < completed.source_system_cutoff_time THEN
    UPDATE SET cutoff_time = completed.source_system_cutoff_time;
