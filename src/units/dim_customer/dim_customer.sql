CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_customer') AS
WITH baseline AS (
    SELECT
        CAST('2013-01-01 00:00:00' AS TIMESTAMP_NTZ) AS start_of_time,
        CAST('2016-06-06 12:31:17' AS TIMESTAMP_NTZ) AS cutoff,
        CAST('9999-12-31 23:59:59.999999' AS TIMESTAMP_NTZ) AS end_of_time,
        2 AS lineage_key
    WHERE :drop = 'D0'
),
customers AS (
    SELECT CustomerID, CustomerName, BillToCustomerID, CustomerCategoryID, BuyingGroupID,
           PrimaryContactPersonID, DeliveryPostalCode, ValidFrom, ValidTo
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.customers')
    WHERE _drop = :drop
    UNION ALL
    SELECT CustomerID, CustomerName, BillToCustomerID, CustomerCategoryID, BuyingGroupID,
           PrimaryContactPersonID, DeliveryPostalCode, ValidFrom, ValidTo
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.customers_archive')
    WHERE _drop = :drop
),
categories AS (
    SELECT CustomerCategoryID, CustomerCategoryName, ValidFrom, ValidTo
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.customercategories')
    WHERE _drop = :drop
    UNION ALL
    SELECT CustomerCategoryID, CustomerCategoryName, ValidFrom, ValidTo
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.customercategories_archive')
    WHERE _drop = :drop
),
buying_groups AS (
    SELECT BuyingGroupID, BuyingGroupName, ValidFrom, ValidTo
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.buyinggroups')
    WHERE _drop = :drop
    UNION ALL
    SELECT BuyingGroupID, BuyingGroupName, ValidFrom, ValidTo
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.buyinggroups_archive')
    WHERE _drop = :drop
),
people AS (
    SELECT PersonID, FullName, ValidFrom, ValidTo
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.people')
    WHERE _drop = :drop
    UNION ALL
    SELECT PersonID, FullName, ValidFrom, ValidTo
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.people_archive')
    WHERE _drop = :drop
),
-- D0 contains the historical buying-group customer cohort.
cohort AS (
    SELECT DISTINCT c.CustomerID
    FROM customers AS c
    CROSS JOIN baseline AS b
    WHERE c.BuyingGroupID IS NOT NULL
      AND c.ValidFrom <= b.start_of_time AND b.start_of_time < c.ValidTo
),
changes AS (
    SELECT c.CustomerID, c.ValidFrom AS change_at
    FROM customers AS c
    UNION
    SELECT c.CustomerID, g.ValidFrom AS change_at
    FROM buying_groups AS g
    JOIN customers AS c ON c.BuyingGroupID = g.BuyingGroupID
        AND c.ValidFrom <= g.ValidFrom AND g.ValidFrom < c.ValidTo
    WHERE g.ValidFrom <> CAST('2020-01-01 00:00:00' AS TIMESTAMP_NTZ)
    UNION
    SELECT c.CustomerID, cc.ValidFrom AS change_at
    FROM categories AS cc
    JOIN customers AS c ON c.CustomerCategoryID = cc.CustomerCategoryID
        AND c.ValidFrom <= cc.ValidFrom AND cc.ValidFrom < c.ValidTo
    WHERE cc.ValidFrom <> CAST('2020-01-01 00:00:00' AS TIMESTAMP_NTZ)
),
versions AS (
    SELECT
        c.CustomerID AS wwi_customer_id,
        c.CustomerName AS customer,
        bt.CustomerName AS bill_to_customer,
        cc.CustomerCategoryName AS category,
        COALESCE(g.BuyingGroupName, 'N/A') AS buying_group,
        p.FullName AS primary_contact,
        c.DeliveryPostalCode AS postal_code,
        e.change_at AS valid_from,
        b.end_of_time,
        b.lineage_key
    FROM changes AS e
    CROSS JOIN baseline AS b
    JOIN cohort AS d0 ON e.CustomerID = d0.CustomerID
    JOIN customers AS c ON e.CustomerID = c.CustomerID
        AND c.ValidFrom <= e.change_at AND e.change_at < c.ValidTo
    JOIN customers AS bt ON c.BillToCustomerID = bt.CustomerID
        AND bt.ValidFrom <= e.change_at AND e.change_at < bt.ValidTo
    JOIN categories AS cc ON c.CustomerCategoryID = cc.CustomerCategoryID
        AND cc.ValidFrom <= e.change_at AND e.change_at < cc.ValidTo
    JOIN people AS p ON c.PrimaryContactPersonID = p.PersonID
        AND p.ValidFrom <= e.change_at AND e.change_at < p.ValidTo
    LEFT JOIN buying_groups AS g ON c.BuyingGroupID = g.BuyingGroupID
        AND g.ValidFrom <= e.change_at AND e.change_at < g.ValidTo
    WHERE e.change_at BETWEEN b.start_of_time AND b.cutoff
)
SELECT
    CAST(ROW_NUMBER() OVER (ORDER BY valid_from, wwi_customer_id) AS INT) AS customer_key,
    CAST(wwi_customer_id AS INT) AS wwi_customer_id,
    CAST(customer AS STRING) AS customer,
    CAST(bill_to_customer AS STRING) AS bill_to_customer,
    CAST(category AS STRING) AS category,
    CAST(buying_group AS STRING) AS buying_group,
    CAST(primary_contact AS STRING) AS primary_contact,
    CAST(postal_code AS STRING) AS postal_code,
    valid_from,
    COALESCE(LEAD(valid_from) OVER (
        PARTITION BY wwi_customer_id ORDER BY valid_from
    ), end_of_time) AS valid_to,
    CAST(lineage_key AS INT) AS lineage_key
FROM versions
UNION ALL
SELECT 0, 0, 'Unknown', 'N/A', 'N/A', 'N/A', 'N/A', 'N/A', start_of_time, end_of_time, 0
FROM baseline;
