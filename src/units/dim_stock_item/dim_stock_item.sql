CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_stock_item') AS
WITH cutover_key_ranges(valid_from, first_id, last_id, id_step, first_key) AS (
  VALUES
    (TIMESTAMP_NTZ '2013-01-01 00:00:00', 219, 1, -1, 1),
    (TIMESTAMP_NTZ '2016-01-01 00:00:00', 221, 220, -1, 220),
    (TIMESTAMP_NTZ '2016-01-02 00:00:00', 223, 222, -1, 222),
    (TIMESTAMP_NTZ '2016-01-04 00:00:00', 225, 224, -1, 224),
    (TIMESTAMP_NTZ '2016-01-05 00:00:00', 227, 226, -1, 226),
    (TIMESTAMP_NTZ '2016-05-31 23:00:00', 66, 58, -1, 228),
    (TIMESTAMP_NTZ '2016-05-31 23:00:00', 15, 4, -1, 237),
    (TIMESTAMP_NTZ '2016-05-31 23:00:00', 57, 16, -1, 249),
    (TIMESTAMP_NTZ '2016-05-31 23:00:00', 2, 1, -1, 291),
    (TIMESTAMP_NTZ '2016-05-31 23:00:00', 219, 153, -1, 293),
    (TIMESTAMP_NTZ '2016-05-31 23:00:00', 137, 118, -1, 360),
    (TIMESTAMP_NTZ '2016-05-31 23:00:00', 149, 142, -1, 380),
    (TIMESTAMP_NTZ '2016-05-31 23:00:00', 152, 150, -1, 388),
    (TIMESTAMP_NTZ '2016-05-31 23:00:00', 75, 75, 1, 391),
    (TIMESTAMP_NTZ '2016-05-31 23:00:00', 72, 67, -1, 392),
    (TIMESTAMP_NTZ '2016-05-31 23:00:00', 3, 3, 1, 398),
    (TIMESTAMP_NTZ '2016-05-31 23:00:00', 76, 117, 1, 399),
    (TIMESTAMP_NTZ '2016-05-31 23:00:00', 138, 141, 1, 441),
    (TIMESTAMP_NTZ '2016-05-31 23:00:00', 220, 227, 1, 445),
    (TIMESTAMP_NTZ '2016-05-31 23:00:00', 74, 73, -1, 453),
    (TIMESTAMP_NTZ '2016-05-31 23:01:00', 66, 58, -1, 455),
    (TIMESTAMP_NTZ '2016-05-31 23:02:00', 65, 64, -1, 464),
    (TIMESTAMP_NTZ '2016-05-31 23:02:00', 66, 66, 1, 466),
    (TIMESTAMP_NTZ '2016-05-31 23:02:00', 58, 63, 1, 467),
    (TIMESTAMP_NTZ '2016-05-31 23:03:00', 64, 65, 1, 473),
    (TIMESTAMP_NTZ '2016-05-31 23:03:00', 74, 73, -1, 475),
    (TIMESTAMP_NTZ '2016-05-31 23:04:00', 142, 149, 1, 477),
    (TIMESTAMP_NTZ '2016-05-31 23:05:00', 150, 152, 1, 485),
    (TIMESTAMP_NTZ '2016-05-31 23:06:00', 67, 75, 1, 488),
    (TIMESTAMP_NTZ '2016-05-31 23:07:00', 137, 118, -1, 497),
    (TIMESTAMP_NTZ '2016-05-31 23:08:00', 118, 137, 1, 517),
    (TIMESTAMP_NTZ '2016-05-31 23:09:00', 15, 4, -1, 537),
    (TIMESTAMP_NTZ '2016-05-31 23:10:00', 16, 57, 1, 549),
    (TIMESTAMP_NTZ '2016-05-31 23:11:00', 4, 15, 1, 591),
    (TIMESTAMP_NTZ '2016-05-31 23:11:00', 1, 2, 1, 603),
    (TIMESTAMP_NTZ '2016-05-31 23:12:00', 153, 219, 1, 605)
),
d0_load AS (
  SELECT
    TIMESTAMP_NTZ '2012-12-31 00:00:00' AS last_cutoff,
    TIMESTAMP_NTZ '2016-06-06 12:31:17' AS new_cutoff,
    5 AS lineage_key
),
stock_items AS (
  SELECT StockItemID, StockItemName, ColorID, UnitPackageID, OuterPackageID, Brand, Size,
         LeadTimeDays, QuantityPerOuter, IsChillerStock, Barcode, UnitPrice,
         RecommendedRetailPrice, TypicalWeightPerUnit, Photo, ValidFrom, ValidTo
  FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.stockitems') WHERE _drop = :drop
  UNION ALL
  SELECT StockItemID, StockItemName, ColorID, UnitPackageID, OuterPackageID, Brand, Size,
         LeadTimeDays, QuantityPerOuter, IsChillerStock, Barcode, UnitPrice,
         RecommendedRetailPrice, TypicalWeightPerUnit, Photo, ValidFrom, ValidTo
  FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.stockitems_archive') WHERE _drop = :drop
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
  SELECT
    si.StockItemID, si.StockItemName, c.ColorName,
    selling.PackageTypeName AS selling_package, buying.PackageTypeName AS buying_package,
    si.Brand, si.Size, si.LeadTimeDays, si.QuantityPerOuter, si.IsChillerStock, si.Barcode,
    si.UnitPrice, si.RecommendedRetailPrice, si.TypicalWeightPerUnit, si.Photo, si.ValidFrom,
    LEAD(si.ValidFrom, 1, TIMESTAMP_NTZ '9999-12-31 23:59:59.999999')
      OVER (PARTITION BY si.StockItemID ORDER BY si.ValidFrom) AS version_end,
    w.lineage_key
  FROM stock_items si
  INNER JOIN d0_load w ON si.ValidFrom > w.last_cutoff AND si.ValidFrom <= w.new_cutoff
  INNER JOIN package_types selling ON si.UnitPackageID = selling.PackageTypeID
    AND si.ValidFrom >= selling.ValidFrom AND si.ValidFrom < selling.ValidTo
  INNER JOIN package_types buying ON si.OuterPackageID = buying.PackageTypeID
    AND si.ValidFrom >= buying.ValidFrom AND si.ValidFrom < buying.ValidTo
  LEFT JOIN colors c ON si.ColorID = c.ColorID
    AND si.ValidFrom >= c.ValidFrom AND si.ValidFrom < c.ValidTo
  WHERE si.ValidFrom < si.ValidTo
),
seeded AS (
  SELECT v.*, k.first_key + (v.StockItemID - k.first_id) * k.id_step AS cutover_key
  FROM versions v
  LEFT JOIN cutover_key_ranges k ON v.ValidFrom = k.valid_from
    AND v.StockItemID BETWEEN LEAST(k.first_id, k.last_id) AND GREATEST(k.first_id, k.last_id)
),
keyed AS (
  SELECT s.*,
    COALESCE(cutover_key,
      (SELECT MAX(first_key + ABS(last_id - first_id)) FROM cutover_key_ranges)
      + ROW_NUMBER() OVER (PARTITION BY cutover_key IS NULL ORDER BY ValidFrom, StockItemID)
    ) AS stock_item_key
  FROM seeded s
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
  CAST(LeadTimeDays AS DECIMAL(18,3)) AS tax_rate,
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
