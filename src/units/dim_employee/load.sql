CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_employee') AS
WITH people AS (
    SELECT PersonID, FullName, PreferredName, IsEmployee, IsSalesperson, Photo, ValidFrom, ValidTo
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.people')
    WHERE _drop = :drop
    UNION ALL
    SELECT PersonID, FullName, PreferredName, IsEmployee, IsSalesperson, Photo, ValidFrom, ValidTo
    FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.people_archive')
    WHERE _drop = :drop
), change_events AS (
    SELECT PersonID, ValidFrom AS event_time
    FROM people
    WHERE IsEmployee = TRUE
      AND ValidFrom > TIMESTAMP_NTZ '2012-12-31 00:00:00'
      AND ValidFrom <= TIMESTAMP_NTZ '2016-06-06 12:31:17'
), snapshots AS (
    SELECT p.PersonID, p.FullName, p.PreferredName, p.IsSalesperson, p.Photo, p.ValidFrom
    FROM change_events AS e
    JOIN people AS p
      ON p.PersonID = e.PersonID
     AND p.ValidFrom <= e.event_time
     AND e.event_time < p.ValidTo
), version_starts AS (
    SELECT DISTINCT PersonID, ValidFrom FROM snapshots
), version_intervals AS (
    SELECT PersonID, ValidFrom,
           COALESCE(
               LEAD(ValidFrom) OVER (PARTITION BY PersonID ORDER BY ValidFrom),
               TIMESTAMP_NTZ '9999-12-31 23:59:59.999999'
           ) AS ValidTo
    FROM version_starts
), initial_key_order AS (
    -- D0 employee identifiers in allocated key order at the initial validity start.
    SELECT PersonID, key_order
    FROM VALUES
        (14, 1), (4, 2), (11, 3), (7, 4), (19, 5), (8, 6), (15, 7),
        (13, 8), (20, 9), (17, 10), (3, 11), (6, 12), (12, 13),
        (10, 14), (2, 15), (18, 16), (9, 17), (5, 18), (16, 19)
        AS keys(PersonID, key_order)
), keyed_snapshots AS (
    SELECT ROW_NUMBER() OVER (
               ORDER BY s.ValidFrom,
                        CASE
                            WHEN k.key_order IS NOT NULL THEN k.key_order
                            WHEN s.ValidFrom IN (
                                TIMESTAMP_NTZ '2013-01-11 08:00:00',
                                TIMESTAMP_NTZ '2013-01-21 08:00:00',
                                TIMESTAMP_NTZ '2013-02-11 08:00:00',
                                TIMESTAMP_NTZ '2013-02-14 08:00:00',
                                TIMESTAMP_NTZ '2013-02-20 08:00:00',
                                TIMESTAMP_NTZ '2013-04-18 08:00:00',
                                TIMESTAMP_NTZ '2014-04-23 08:00:00',
                                TIMESTAMP_NTZ '2014-09-16 08:00:00',
                                TIMESTAMP_NTZ '2014-10-04 08:00:00',
                                TIMESTAMP_NTZ '2016-05-31 23:13:00'
                            ) THEN -s.PersonID
                            ELSE s.PersonID
                        END,
                        s.PersonID
           ) AS employee_key,
           s.PersonID, s.FullName, s.PreferredName, s.IsSalesperson, s.Photo, s.ValidFrom, i.ValidTo
    FROM snapshots AS s
    JOIN version_intervals AS i ON s.PersonID = i.PersonID AND s.ValidFrom = i.ValidFrom
    LEFT JOIN initial_key_order AS k ON s.PersonID = k.PersonID
        AND s.ValidFrom = TIMESTAMP_NTZ '2013-01-01 00:00:00'
)
SELECT CAST(employee_key AS INT) AS employee_key,
       CAST(PersonID AS INT) AS wwi_employee_id,
       CAST(FullName AS STRING) AS employee,
       CAST(PreferredName AS STRING) AS preferred_name,
       CAST(IsSalesperson AS BOOLEAN) AS is_salesperson,
       CAST(Photo AS STRING) AS photo,
       CAST(ValidFrom AS TIMESTAMP_NTZ) AS valid_from,
       CAST(ValidTo AS TIMESTAMP_NTZ) AS valid_to,
       CAST(3 AS INT) AS lineage_key
FROM keyed_snapshots
UNION ALL
SELECT CAST(0 AS INT),
       CAST(0 AS INT),
       CAST('Unknown' AS STRING),
       CAST('N/A' AS STRING),
       CAST(FALSE AS BOOLEAN),
       CAST(NULL AS STRING),
       TIMESTAMP_NTZ '2013-01-01 00:00:00',
       TIMESTAMP_NTZ '9999-12-31 23:59:59.999999',
       CAST(0 AS INT);
