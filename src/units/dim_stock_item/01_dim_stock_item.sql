CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_stock_item') AS
WITH load_windows AS (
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
keyed AS (
  SELECT v.*,
         ROW_NUMBER() OVER (ORDER BY lineage_key, ValidFrom, StockItemID) AS stock_item_key
  FROM versions v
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
  CAST(TaxRate AS DECIMAL(18,3)) AS tax_rate,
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
