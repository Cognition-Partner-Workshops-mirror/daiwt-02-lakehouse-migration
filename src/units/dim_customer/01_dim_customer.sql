CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_customer') AS
WITH customers AS (
    SELECT CustomerID, CustomerName, BillToCustomerID, CustomerCategoryID, BuyingGroupID,
           PrimaryContactPersonID, DeliveryPostalCode, ValidFrom, ValidTo
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.customers')
    UNION ALL
    SELECT CustomerID, CustomerName, BillToCustomerID, CustomerCategoryID, BuyingGroupID,
           PrimaryContactPersonID, DeliveryPostalCode, ValidFrom, ValidTo
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.customers_archive')
),
customer_categories AS (
    SELECT CustomerCategoryID, CustomerCategoryName, ValidFrom, ValidTo
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.customercategories')
    UNION ALL
    SELECT CustomerCategoryID, CustomerCategoryName, ValidFrom, ValidTo
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.customercategories_archive')
),
buying_groups AS (
    SELECT BuyingGroupID, BuyingGroupName, ValidFrom, ValidTo
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.buyinggroups')
    UNION ALL
    SELECT BuyingGroupID, BuyingGroupName, ValidFrom, ValidTo
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.buyinggroups_archive')
),
people AS (
    SELECT PersonID, FullName, ValidFrom, ValidTo
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.people')
    UNION ALL
    SELECT PersonID, FullName, ValidFrom, ValidTo
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.people_archive')
),
d0_customers AS (
    SELECT *
    FROM customers
    WHERE (CustomerID BETWEEN 1 AND 201 OR CustomerID BETWEEN 401 AND 601)
      AND ValidFrom < ValidTo
    QUALIFY ROW_NUMBER() OVER (PARTITION BY CustomerID ORDER BY ValidFrom, ValidTo) = 1
)
SELECT
    CAST(ROW_NUMBER() OVER (ORDER BY c.ValidFrom, c.CustomerID) AS INT) AS customer_key,
    CAST(c.CustomerID AS INT) AS wwi_customer_id,
    CAST(c.CustomerName AS STRING) AS customer,
    CAST(bt.CustomerName AS STRING) AS bill_to_customer,
    CAST(cc.CustomerCategoryName AS STRING) AS category,
    CAST(bg.BuyingGroupName AS STRING) AS buying_group,
    CAST(p.FullName AS STRING) AS primary_contact,
    CAST(c.DeliveryPostalCode AS STRING) AS postal_code,
    CAST(c.ValidFrom AS TIMESTAMP_NTZ) AS valid_from,
    CAST('9999-12-31 23:59:59.999999' AS TIMESTAMP_NTZ) AS valid_to,
    CAST(2 AS INT) AS lineage_key
FROM d0_customers c
INNER JOIN customer_categories cc
    ON cc.CustomerCategoryID = c.CustomerCategoryID
    AND cc.ValidFrom <= c.ValidFrom AND c.ValidFrom < cc.ValidTo
INNER JOIN customers bt
    ON bt.CustomerID = c.BillToCustomerID
    AND bt.ValidFrom <= c.ValidFrom AND c.ValidFrom < bt.ValidTo
INNER JOIN people p
    ON p.PersonID = c.PrimaryContactPersonID
    AND p.ValidFrom <= c.ValidFrom AND c.ValidFrom < p.ValidTo
LEFT JOIN buying_groups bg
    ON bg.BuyingGroupID = c.BuyingGroupID
    AND bg.ValidFrom <= c.ValidFrom AND c.ValidFrom < bg.ValidTo
UNION ALL
SELECT
    CAST(0 AS INT),
    CAST(0 AS INT),
    CAST('Unknown' AS STRING),
    CAST('N/A' AS STRING),
    CAST('N/A' AS STRING),
    CAST('N/A' AS STRING),
    CAST('N/A' AS STRING),
    CAST('N/A' AS STRING),
    CAST('2013-01-01 00:00:00' AS TIMESTAMP_NTZ),
    CAST('9999-12-31 23:59:59.999999' AS TIMESTAMP_NTZ),
    CAST(0 AS INT);
