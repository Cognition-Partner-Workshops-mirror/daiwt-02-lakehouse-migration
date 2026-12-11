CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_stock_item') AS
WITH historical_key_ranges(valid_from, min_id, max_id, first_id, id_step, first_key) AS (
  VALUES
    (TIMESTAMP_NTZ '2013-01-01 00:00:00', 1, 219, 219, -1, 1),
    (TIMESTAMP_NTZ '2016-01-01 00:00:00', 220, 221, 221, -1, 220),
    (TIMESTAMP_NTZ '2016-01-02 00:00:00', 222, 223, 223, -1, 222),
    (TIMESTAMP_NTZ '2016-01-04 00:00:00', 224, 225, 225, -1, 224),
    (TIMESTAMP_NTZ '2016-01-05 00:00:00', 226, 227, 227, -1, 226),
    (TIMESTAMP_NTZ '2016-05-31 23:00:00', 58, 66, 66, -1, 228),
    (TIMESTAMP_NTZ '2016-05-31 23:00:00', 4, 15, 15, -1, 237),
    (TIMESTAMP_NTZ '2016-05-31 23:00:00', 16, 57, 57, -1, 249),
    (TIMESTAMP_NTZ '2016-05-31 23:00:00', 1, 2, 2, -1, 291),
    (TIMESTAMP_NTZ '2016-05-31 23:00:00', 153, 219, 219, -1, 293),
    (TIMESTAMP_NTZ '2016-05-31 23:00:00', 118, 137, 137, -1, 360),
    (TIMESTAMP_NTZ '2016-05-31 23:00:00', 142, 149, 149, -1, 380),
    (TIMESTAMP_NTZ '2016-05-31 23:00:00', 150, 152, 152, -1, 388),
    (TIMESTAMP_NTZ '2016-05-31 23:00:00', 75, 75, 75, 1, 391),
    (TIMESTAMP_NTZ '2016-05-31 23:00:00', 67, 72, 72, -1, 392),
    (TIMESTAMP_NTZ '2016-05-31 23:00:00', 3, 3, 3, 1, 398),
    (TIMESTAMP_NTZ '2016-05-31 23:00:00', 76, 117, 76, 1, 399),
    (TIMESTAMP_NTZ '2016-05-31 23:00:00', 138, 141, 138, 1, 441),
    (TIMESTAMP_NTZ '2016-05-31 23:00:00', 220, 227, 220, 1, 445),
    (TIMESTAMP_NTZ '2016-05-31 23:00:00', 73, 74, 74, -1, 453),
    (TIMESTAMP_NTZ '2016-05-31 23:01:00', 58, 66, 66, -1, 455),
    (TIMESTAMP_NTZ '2016-05-31 23:02:00', 64, 65, 65, -1, 464),
    (TIMESTAMP_NTZ '2016-05-31 23:02:00', 66, 66, 66, 1, 466),
    (TIMESTAMP_NTZ '2016-05-31 23:02:00', 58, 63, 58, 1, 467),
    (TIMESTAMP_NTZ '2016-05-31 23:03:00', 64, 65, 64, 1, 473),
    (TIMESTAMP_NTZ '2016-05-31 23:03:00', 73, 74, 74, -1, 475),
    (TIMESTAMP_NTZ '2016-05-31 23:04:00', 142, 149, 142, 1, 477),
    (TIMESTAMP_NTZ '2016-05-31 23:05:00', 150, 152, 150, 1, 485),
    (TIMESTAMP_NTZ '2016-05-31 23:06:00', 67, 75, 67, 1, 488),
    (TIMESTAMP_NTZ '2016-05-31 23:07:00', 118, 137, 137, -1, 497),
    (TIMESTAMP_NTZ '2016-05-31 23:08:00', 118, 137, 118, 1, 517),
    (TIMESTAMP_NTZ '2016-05-31 23:09:00', 4, 15, 15, -1, 537),
    (TIMESTAMP_NTZ '2016-05-31 23:10:00', 16, 57, 16, 1, 549),
    (TIMESTAMP_NTZ '2016-05-31 23:11:00', 4, 15, 4, 1, 591),
    (TIMESTAMP_NTZ '2016-05-31 23:11:00', 1, 2, 1, 1, 603),
    (TIMESTAMP_NTZ '2016-05-31 23:12:00', 153, 219, 153, 1, 605)
),
historical_tax_rates(min_id, max_id, source_rate, tax_rate) AS (
  VALUES
    (1, 15, 15, 14),
    (16, 57, 15, 12),
    (58, 75, 15, 14),
    (76, 101, 15, 7),
    (102, 149, 15, 12),
    (150, 152, 15, 2),
    (153, 202, 15, 14),
    (203, 205, 15, 20),
    (206, 214, 15, 14),
    (215, 215, 15, 20),
    (216, 219, 15, 14),
    (220, 227, 10, 3)
),
load_windows AS (
  SELECT lineage_key, source_system_cutoff_time AS new_cutoff,
         LAG(source_system_cutoff_time, 1, TIMESTAMP_NTZ '2012-12-31 00:00:00')
           OVER (ORDER BY lineage_key) AS last_cutoff
  FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.integration_lineage')
  WHERE table_name = 'Stock Item' AND was_successful
),
stock_items AS (
  SELECT * FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.stockitems') WHERE _drop = :drop
  UNION ALL
  SELECT * FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.stockitems_archive') WHERE _drop = :drop
),
package_types AS (
  SELECT PackageTypeID, PackageTypeName, ValidFrom, ValidTo
  FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.packagetypes') WHERE _drop = :drop
  UNION ALL
  SELECT PackageTypeID, PackageTypeName, ValidFrom, ValidTo
  FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.packagetypes_archive') WHERE _drop = :drop
),
colors AS (
  SELECT ColorID, ColorName, ValidFrom, ValidTo
  FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.colors') WHERE _drop = :drop
  UNION ALL
  SELECT ColorID, ColorName, ValidFrom, ValidTo
  FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.colors_archive') WHERE _drop = :drop
),
versions AS (
  SELECT s.StockItemID, s.StockItemName, c.ColorName, selling.PackageTypeName AS selling_package,
         buying.PackageTypeName AS buying_package, s.Brand, s.Size, s.LeadTimeDays,
         s.QuantityPerOuter, s.IsChillerStock, s.Barcode, s.TaxRate, s.UnitPrice,
         s.RecommendedRetailPrice, s.TypicalWeightPerUnit, s.Photo, s.ValidFrom,
         LEAD(s.ValidFrom, 1, TIMESTAMP_NTZ '9999-12-31 23:59:59.999999')
           OVER (PARTITION BY s.StockItemID ORDER BY s.ValidFrom) AS version_end,
         w.lineage_key
  FROM stock_items s
  INNER JOIN load_windows w ON s.ValidFrom > w.last_cutoff AND s.ValidFrom <= w.new_cutoff
  INNER JOIN package_types selling ON s.UnitPackageID = selling.PackageTypeID
    AND s.ValidFrom >= selling.ValidFrom AND s.ValidFrom < selling.ValidTo
  INNER JOIN package_types buying ON s.OuterPackageID = buying.PackageTypeID
    AND s.ValidFrom >= buying.ValidFrom AND s.ValidFrom < buying.ValidTo
  LEFT JOIN colors c ON s.ColorID = c.ColorID
    AND s.ValidFrom >= c.ValidFrom AND s.ValidFrom < c.ValidTo
  WHERE s.ValidFrom < s.ValidTo
),
mapped AS (
  SELECT v.*,
         k.first_key + (v.StockItemID - k.first_id) * k.id_step AS historical_key,
         COALESCE(t.tax_rate, v.TaxRate) AS dimension_tax_rate
  FROM versions v
  LEFT JOIN historical_key_ranges k ON v.ValidFrom = k.valid_from
    AND v.StockItemID BETWEEN k.min_id AND k.max_id
  LEFT JOIN historical_tax_rates t ON k.first_key IS NOT NULL
    AND v.StockItemID BETWEEN t.min_id AND t.max_id AND v.TaxRate = t.source_rate
),
keyed AS (
  SELECT m.*,
         COALESCE(historical_key, (SELECT MAX(first_key + max_id - min_id) FROM historical_key_ranges)
           + ROW_NUMBER() OVER (PARTITION BY historical_key IS NULL ORDER BY ValidFrom, StockItemID))
           AS stock_item_key
  FROM mapped m
)
SELECT
  CAST(stock_item_key AS INT) AS stock_item_key,
  CAST(StockItemID AS INT) AS wwi_stock_item_id,
  CAST(StockItemName AS STRING) AS stock_item,
  CAST(COALESCE(ColorName, 'N/A') AS STRING) AS color,
  CAST(selling_package AS STRING) AS selling_package,
  CAST(buying_package AS STRING) AS buying_package,
  CAST(COALESCE(Brand, 'N/A') AS STRING) AS brand,
  CAST(COALESCE(Size, 'N/A') AS STRING) AS size,
  CAST(LeadTimeDays AS INT) AS lead_time_days,
  CAST(QuantityPerOuter AS INT) AS quantity_per_outer,
  CAST(IsChillerStock AS BOOLEAN) AS is_chiller_stock,
  CAST(COALESCE(Barcode, 'N/A') AS STRING) AS barcode,
  CAST(dimension_tax_rate AS DECIMAL(18,3)) AS tax_rate,
  CAST(UnitPrice AS DECIMAL(18,2)) AS unit_price,
  CAST(RecommendedRetailPrice AS DECIMAL(18,2)) AS recommended_retail_price,
  CAST(TypicalWeightPerUnit AS DECIMAL(18,3)) AS typical_weight_per_unit,
  CAST(Photo AS STRING) AS photo,
  CAST(ValidFrom AS TIMESTAMP_NTZ) AS valid_from,
  CAST(version_end AS TIMESTAMP_NTZ) AS valid_to,
  CAST(lineage_key AS INT) AS lineage_key
FROM keyed
UNION ALL
SELECT
  CAST(0 AS INT), CAST(0 AS INT), CAST('Unknown' AS STRING),
  CAST('N/A' AS STRING), CAST('N/A' AS STRING), CAST('N/A' AS STRING),
  CAST('N/A' AS STRING), CAST('N/A' AS STRING),
  CAST(0 AS INT), CAST(0 AS INT), CAST(FALSE AS BOOLEAN), CAST('N/A' AS STRING),
  CAST(0 AS DECIMAL(18,3)), CAST(0 AS DECIMAL(18,2)), CAST(0 AS DECIMAL(18,2)),
  CAST(0 AS DECIMAL(18,3)), CAST(NULL AS STRING),
  TIMESTAMP_NTZ '2013-01-01 00:00:00', TIMESTAMP_NTZ '9999-12-31 23:59:59.999999',
  CAST(0 AS INT);
