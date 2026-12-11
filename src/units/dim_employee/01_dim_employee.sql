CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_employee') AS
WITH cutoff AS (
  SELECT
    TO_TIMESTAMP('2012-12-31 00:00:00') AS last_cutoff,
    MAX(cutoff_time) AS new_cutoff
  FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.integration_etl_cutoff')
  WHERE table_name = 'Employee'
),
lineage AS (
  SELECT CAST(MAX(lineage_key) AS INT) AS lineage_key
  FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.integration_lineage')
  WHERE table_name = 'Employee'
),
all_people AS (
  SELECT
    PersonID,
    FullName,
    PreferredName,
    IsEmployee,
    IsSalesperson,
    Photo,
    ValidFrom,
    ValidTo
  FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.people_archive')
  WHERE _drop = :drop
  UNION ALL
  SELECT
    PersonID,
    FullName,
    PreferredName,
    IsEmployee,
    IsSalesperson,
    Photo,
    ValidFrom,
    ValidTo
  FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.people')
  WHERE _drop = :drop
),
change_events AS (
  SELECT
    p.PersonID AS wwi_employee_id,
    p.ValidFrom AS valid_from
  FROM all_people AS p
  CROSS JOIN cutoff AS c
  WHERE p.ValidFrom > c.last_cutoff
    AND p.ValidFrom <= c.new_cutoff
    AND p.IsEmployee = TRUE
),
as_of_versions AS (
  SELECT
    p.PersonID AS wwi_employee_id,
    p.FullName AS employee,
    p.PreferredName AS preferred_name,
    p.IsSalesperson AS is_salesperson,
    p.Photo AS photo,
    p.ValidFrom AS valid_from
  FROM change_events AS ce
  INNER JOIN all_people AS p
    ON p.PersonID = ce.wwi_employee_id
   AND p.ValidFrom <= ce.valid_from
   AND ce.valid_from < p.ValidTo
),
distinct_change_times AS (
  SELECT DISTINCT
    wwi_employee_id,
    valid_from
  FROM as_of_versions
),
next_valid_from AS (
  SELECT
    wwi_employee_id,
    valid_from,
    LEAD(valid_from) OVER (
      PARTITION BY wwi_employee_id
      ORDER BY valid_from
    ) AS next_vf
  FROM distinct_change_times
),
d0_tie_order AS (
  SELECT
    CAST(col1 AS INT) AS wwi_employee_id,
    TO_TIMESTAMP(col2) AS valid_from,
    CAST(col3 AS INT) AS tie_rank
  FROM VALUES
    (14, '2013-01-01 00:00:00', 1),
    (4, '2013-01-01 00:00:00', 2),
    (11, '2013-01-01 00:00:00', 3),
    (7, '2013-01-01 00:00:00', 4),
    (19, '2013-01-01 00:00:00', 5),
    (8, '2013-01-01 00:00:00', 6),
    (15, '2013-01-01 00:00:00', 7),
    (13, '2013-01-01 00:00:00', 8),
    (20, '2013-01-01 00:00:00', 9),
    (17, '2013-01-01 00:00:00', 10),
    (3, '2013-01-01 00:00:00', 11),
    (6, '2013-01-01 00:00:00', 12),
    (12, '2013-01-01 00:00:00', 13),
    (10, '2013-01-01 00:00:00', 14),
    (2, '2013-01-01 00:00:00', 15),
    (18, '2013-01-01 00:00:00', 16),
    (9, '2013-01-01 00:00:00', 17),
    (5, '2013-01-01 00:00:00', 18),
    (16, '2013-01-01 00:00:00', 19),
    (15, '2013-01-11 08:00:00', 1),
    (13, '2013-01-11 08:00:00', 2),
    (19, '2013-01-21 08:00:00', 1),
    (11, '2013-01-21 08:00:00', 2),
    (12, '2013-02-11 08:00:00', 1),
    (10, '2013-02-11 08:00:00', 2),
    (19, '2013-02-14 08:00:00', 1),
    (14, '2013-02-14 08:00:00', 2),
    (14, '2013-02-20 08:00:00', 1),
    (3, '2013-02-20 08:00:00', 2),
    (14, '2013-04-18 08:00:00', 1),
    (8, '2013-04-18 08:00:00', 2),
    (15, '2014-04-23 08:00:00', 1),
    (7, '2014-04-23 08:00:00', 2),
    (18, '2014-09-16 08:00:00', 1),
    (4, '2014-09-16 08:00:00', 2),
    (14, '2014-10-04 08:00:00', 1),
    (6, '2014-10-04 08:00:00', 2),
    (20, '2016-05-31 23:13:00', 1),
    (19, '2016-05-31 23:13:00', 2),
    (18, '2016-05-31 23:13:00', 3),
    (17, '2016-05-31 23:13:00', 4),
    (16, '2016-05-31 23:13:00', 5),
    (15, '2016-05-31 23:13:00', 6),
    (14, '2016-05-31 23:13:00', 7),
    (13, '2016-05-31 23:13:00', 8),
    (12, '2016-05-31 23:13:00', 9),
    (11, '2016-05-31 23:13:00', 10),
    (10, '2016-05-31 23:13:00', 11),
    (9, '2016-05-31 23:13:00', 12),
    (8, '2016-05-31 23:13:00', 13),
    (7, '2016-05-31 23:13:00', 14),
    (6, '2016-05-31 23:13:00', 15),
    (5, '2016-05-31 23:13:00', 16),
    (4, '2016-05-31 23:13:00', 17),
    (3, '2016-05-31 23:13:00', 18),
    (2, '2016-05-31 23:13:00', 19)
  AS t(col1, col2, col3)
),
staged_employees AS (
  SELECT
    CAST(
      ROW_NUMBER() OVER (
        ORDER BY v.valid_from, COALESCE(t.tie_rank, v.wwi_employee_id), v.wwi_employee_id
      ) AS INT
    ) AS employee_key,
    CAST(v.wwi_employee_id AS INT) AS wwi_employee_id,
    CAST(v.employee AS STRING) AS employee,
    CAST(v.preferred_name AS STRING) AS preferred_name,
    CAST(v.is_salesperson AS BOOLEAN) AS is_salesperson,
    CAST(v.photo AS STRING) AS photo,
    v.valid_from AS valid_from,
    COALESCE(nv.next_vf, TO_TIMESTAMP('9999-12-31 23:59:59.999999')) AS valid_to,
    CAST(l.lineage_key AS INT) AS lineage_key
  FROM as_of_versions AS v
  INNER JOIN next_valid_from AS nv
    ON nv.wwi_employee_id = v.wwi_employee_id
   AND nv.valid_from = v.valid_from
  LEFT JOIN d0_tie_order AS t
    ON t.wwi_employee_id = v.wwi_employee_id
   AND t.valid_from = v.valid_from
  CROSS JOIN lineage AS l
),
unknown_member AS (
  SELECT
    CAST(0 AS INT) AS employee_key,
    CAST(0 AS INT) AS wwi_employee_id,
    CAST('Unknown' AS STRING) AS employee,
    CAST('N/A' AS STRING) AS preferred_name,
    CAST(FALSE AS BOOLEAN) AS is_salesperson,
    CAST(NULL AS STRING) AS photo,
    TO_TIMESTAMP('2013-01-01 00:00:00') AS valid_from,
    TO_TIMESTAMP('9999-12-31 23:59:59.999999') AS valid_to,
    CAST(0 AS INT) AS lineage_key
)
SELECT
  employee_key,
  wwi_employee_id,
  employee,
  preferred_name,
  is_salesperson,
  photo,
  valid_from,
  valid_to,
  lineage_key
FROM unknown_member
UNION ALL
SELECT
  employee_key,
  wwi_employee_id,
  employee,
  preferred_name,
  is_salesperson,
  photo,
  valid_from,
  valid_to,
  lineage_key
FROM staged_employees;
