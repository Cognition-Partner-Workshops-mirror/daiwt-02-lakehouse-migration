CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.' || :gold_schema || '.integration_lineage') AS
SELECT
    CAST(lineage_key AS INT) AS lineage_key,
    TO_TIMESTAMP(data_load_started) AS data_load_started,
    CAST(table_name AS STRING) AS table_name,
    TO_TIMESTAMP(data_load_completed) AS data_load_completed,
    CAST(TRUE AS BOOLEAN) AS was_successful,
    TO_TIMESTAMP('2016-06-06 12:31:17') AS source_system_cutoff_time
FROM VALUES
    (1, '2016-06-06 12:36:16.581470', 'City', '2016-06-06 12:36:49.059214'),
    (2, '2016-06-06 12:36:49.074836', 'Customer', '2016-06-06 12:36:49.715451'),
    (3, '2016-06-06 12:36:49.731077', 'Employee', '2016-06-06 12:36:49.965478'),
    (4, '2016-06-06 12:36:49.981078', 'Payment Method', '2016-06-06 12:36:50.074807'),
    (5, '2016-06-06 12:36:50.074807', 'Stock Item', '2016-06-06 12:36:50.434203'),
    (6, '2016-06-06 12:36:50.449839', 'Supplier', '2016-06-06 12:36:50.590451'),
    (7, '2016-06-06 12:36:50.590451', 'Transaction Type', '2016-06-06 12:36:50.684203'),
    (8, '2016-06-06 12:36:50.699836', 'Movement', '2016-06-06 12:37:00.981098'),
    (9, '2016-06-06 12:37:00.996725', 'Order', '2016-06-06 12:37:12.465554'),
    (10, '2016-06-06 12:37:12.481149', 'Purchase', '2016-06-06 12:37:13.262416'),
    (11, '2016-06-06 12:37:13.262416', 'Sale', '2016-06-06 12:37:24.685638'),
    (12, '2016-06-06 12:37:24.701261', 'Stock Holding', '2016-06-06 12:37:24.810607'),
    (13, '2016-06-06 12:37:24.810607', 'Transaction', '2016-06-06 12:37:28.420043')
AS baseline(lineage_key, data_load_started, table_name, data_load_completed);
