CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.' || :gold_schema || '.integration_etl_cutoff') AS
SELECT table_name, source_system_cutoff_time AS cutoff_time
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.integration_lineage')
UNION ALL
SELECT CAST('Date' AS STRING), CAST('2012-12-31 00:00:00' AS TIMESTAMP_NTZ);
