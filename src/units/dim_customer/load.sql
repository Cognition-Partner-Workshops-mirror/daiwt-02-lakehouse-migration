CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_customer') AS
WITH settings AS (
    SELECT CAST('2013-01-01 00:00:00' AS TIMESTAMP_NTZ) AS baseline_at,
           CAST('9999-12-31 23:59:59.999999' AS TIMESTAMP_NTZ) AS end_of_time
), run_windows AS (
    SELECT 1 AS run_number, 15 AS lineage_key,
           CAST('2016-06-06 12:31:17' AS TIMESTAMP_NTZ) AS last_cutoff,
           CAST('2016-06-14 00:00:00' AS TIMESTAMP_NTZ) AS new_cutoff
    UNION ALL
    SELECT 2, 28, CAST('2016-06-14 00:00:00' AS TIMESTAMP_NTZ),
           CAST('2016-06-21 00:00:00' AS TIMESTAMP_NTZ)
), customer_source AS (
    SELECT * FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.customers')
    UNION ALL
    SELECT * FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.customers_archive')
), category_source AS (
    SELECT * FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.customercategories')
    UNION ALL
    SELECT * FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.customercategories_archive')
), group_source AS (
    SELECT * FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.buyinggroups')
    UNION ALL
    SELECT * FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.buyinggroups_archive')
), person_source AS (
    SELECT * FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.people')
    UNION ALL
    SELECT * FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.people_archive')
), customers AS (
    SELECT CustomerID, CustomerName, BillToCustomerID, CustomerCategoryID, BuyingGroupID,
           PrimaryContactPersonID, DeliveryPostalCode,
           CAST(ValidFrom AS TIMESTAMP_NTZ) AS ValidFrom, CAST(ValidTo AS TIMESTAMP_NTZ) AS ValidTo
    FROM customer_source
    WHERE _drop = :drop AND ValidFrom < ValidTo
), categories AS (
    SELECT CustomerCategoryID, CustomerCategoryName,
           CAST(ValidFrom AS TIMESTAMP_NTZ) AS ValidFrom, CAST(ValidTo AS TIMESTAMP_NTZ) AS ValidTo
    FROM category_source
    WHERE _drop = :drop AND ValidFrom < ValidTo
), buying_groups AS (
    SELECT BuyingGroupID, BuyingGroupName,
           CAST(ValidFrom AS TIMESTAMP_NTZ) AS ValidFrom, CAST(ValidTo AS TIMESTAMP_NTZ) AS ValidTo
    FROM group_source
    WHERE _drop = :drop AND ValidFrom < ValidTo
), people AS (
    SELECT PersonID, FullName,
           CAST(ValidFrom AS TIMESTAMP_NTZ) AS ValidFrom, CAST(ValidTo AS TIMESTAMP_NTZ) AS ValidTo
    FROM person_source
    WHERE _drop = :drop AND ValidFrom < ValidTo
), events AS (
    SELECT c.CustomerID, s.baseline_at AS event_at, 0 AS run_number, 2 AS lineage_key
    FROM customers c
    CROSS JOIN settings s
    WHERE c.ValidFrom <= s.baseline_at AND s.baseline_at < c.ValidTo
      AND c.BuyingGroupID IS NOT NULL
    UNION
    SELECT CustomerID, ValidFrom, w.run_number, w.lineage_key
    FROM customers
    JOIN run_windows w ON ValidFrom > w.last_cutoff AND ValidFrom <= w.new_cutoff
    WHERE w.run_number <= CAST(SUBSTRING(:drop, 2) AS INT)
    UNION
    SELECT c.CustomerID, cc.ValidFrom, w.run_number, w.lineage_key
    FROM categories cc
    JOIN run_windows w ON cc.ValidFrom > w.last_cutoff AND cc.ValidFrom <= w.new_cutoff
    JOIN customers c ON c.CustomerCategoryID = cc.CustomerCategoryID
        AND c.ValidFrom <= cc.ValidFrom AND cc.ValidFrom < c.ValidTo
    WHERE w.run_number <= CAST(SUBSTRING(:drop, 2) AS INT)
    UNION
    SELECT c.CustomerID, bg.ValidFrom, w.run_number, w.lineage_key
    FROM buying_groups bg
    JOIN run_windows w ON bg.ValidFrom > w.last_cutoff AND bg.ValidFrom <= w.new_cutoff
    JOIN customers c ON c.BuyingGroupID = bg.BuyingGroupID
        AND c.ValidFrom <= bg.ValidFrom AND bg.ValidFrom < c.ValidTo
    WHERE w.run_number <= CAST(SUBSTRING(:drop, 2) AS INT)
), versions AS (
    SELECT e.CustomerID, c.CustomerName, bt.CustomerName AS bill_to_name,
           cc.CustomerCategoryName, bg.BuyingGroupName, p.FullName, c.DeliveryPostalCode,
           e.event_at, e.run_number, e.lineage_key
    FROM events e
    JOIN customers c ON c.CustomerID = e.CustomerID
        AND c.ValidFrom <= e.event_at AND e.event_at < c.ValidTo
    JOIN customers bt ON bt.CustomerID = c.BillToCustomerID
        AND bt.ValidFrom <= e.event_at AND e.event_at < bt.ValidTo
    JOIN categories cc ON cc.CustomerCategoryID = c.CustomerCategoryID
        AND cc.ValidFrom <= e.event_at AND e.event_at < cc.ValidTo
    JOIN people p ON p.PersonID = c.PrimaryContactPersonID
        AND p.ValidFrom <= e.event_at AND e.event_at < p.ValidTo
    LEFT JOIN buying_groups bg ON bg.BuyingGroupID = c.BuyingGroupID
        AND bg.ValidFrom <= e.event_at AND e.event_at < bg.ValidTo
)
SELECT CAST(ROW_NUMBER() OVER (ORDER BY run_number, event_at, CustomerID) AS INT) AS customer_key,
       CAST(CustomerID AS INT) AS wwi_customer_id,
       CAST(CustomerName AS STRING) AS customer,
       CAST(bill_to_name AS STRING) AS bill_to_customer,
       CAST(CustomerCategoryName AS STRING) AS category,
       CAST(BuyingGroupName AS STRING) AS buying_group,
       CAST(FullName AS STRING) AS primary_contact,
       CAST(DeliveryPostalCode AS STRING) AS postal_code,
       CAST(event_at AS TIMESTAMP_NTZ) AS valid_from,
       CAST(COALESCE(LEAD(event_at) OVER (PARTITION BY CustomerID ORDER BY event_at), s.end_of_time)
            AS TIMESTAMP_NTZ) AS valid_to,
       CAST(lineage_key AS INT) AS lineage_key
FROM versions
CROSS JOIN settings s
UNION ALL
SELECT CAST(0 AS INT), CAST(0 AS INT), CAST('Unknown' AS STRING), CAST('N/A' AS STRING),
       CAST('N/A' AS STRING), CAST('N/A' AS STRING), CAST('N/A' AS STRING), CAST('N/A' AS STRING),
       CAST(baseline_at AS TIMESTAMP_NTZ), CAST(end_of_time AS TIMESTAMP_NTZ), CAST(0 AS INT)
FROM settings;
