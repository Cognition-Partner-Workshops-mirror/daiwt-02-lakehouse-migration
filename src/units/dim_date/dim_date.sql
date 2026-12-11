CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_date') AS
WITH dates AS (
  SELECT EXPLODE(SEQUENCE(DATE '2013-01-01', DATE '2016-12-31', INTERVAL 1 DAY)) AS date
),
calendar AS (
  SELECT
    date,
    DAY(date) AS day_number,
    DATE_FORMAT(date, 'MMMM') AS month_name,
    DATE_FORMAT(date, 'MMM') AS short_month,
    MONTH(date) AS calendar_month_number,
    YEAR(date) AS calendar_year
  FROM dates
),
fiscal AS (
  SELECT
    *,
    (calendar_month_number + 1) % 12 + 1 AS fiscal_month_number,
    calendar_year + CASE WHEN calendar_month_number >= 11 THEN 1 ELSE 0 END AS fiscal_year
  FROM calendar
)
SELECT
  CAST(date AS DATE) AS date,
  CAST(day_number AS INT) AS day_number,
  CAST(day_number AS STRING) AS day,
  CAST(month_name AS STRING) AS month,
  CAST(short_month AS STRING) AS short_month,
  CAST(calendar_month_number AS INT) AS calendar_month_number,
  CAST(CONCAT('CY', CAST(calendar_year AS STRING), '-', short_month) AS STRING) AS calendar_month_label,
  CAST(calendar_year AS INT) AS calendar_year,
  CAST(CONCAT('CY', CAST(calendar_year AS STRING)) AS STRING) AS calendar_year_label,
  CAST(fiscal_month_number AS INT) AS fiscal_month_number,
  CAST(CONCAT('FY', CAST(fiscal_year AS STRING), '-', short_month) AS STRING) AS fiscal_month_label,
  CAST(fiscal_year AS INT) AS fiscal_year,
  CAST(CONCAT('FY', CAST(fiscal_year AS STRING)) AS STRING) AS fiscal_year_label,
  CAST(WEEKOFYEAR(date) AS INT) AS iso_week_number
FROM fiscal;
