CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_stock_holding') AS
WITH latest_stock_item AS (
  SELECT
    wwi_stock_item_id,
    stock_item_key,
    ROW_NUMBER() OVER (
      PARTITION BY wwi_stock_item_id
      ORDER BY valid_to DESC, stock_item_key DESC
    ) AS rn
  FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_stock_item')
),
latest_lineage AS (
  SELECT
    MAX(lineage_key) AS lineage_key
  FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.integration_lineage')
  WHERE table_name = 'Stock Holding'
)
SELECT
  CAST(ROW_NUMBER() OVER (ORDER BY sih.StockItemID) AS BIGINT) AS stock_holding_key,
  CAST(COALESCE(si.stock_item_key, 0) AS INT) AS stock_item_key,
  CAST(sih.QuantityOnHand AS INT) AS quantity_on_hand,
  CAST(sih.BinLocation AS STRING) AS bin_location,
  CAST(sih.LastStocktakeQuantity AS INT) AS last_stocktake_quantity,
  CAST(
    CASE
      WHEN sih.LastCostPrice >= 0 THEN FLOOR(sih.LastCostPrice)
      ELSE CEIL(sih.LastCostPrice)
    END AS DECIMAL(18, 2)
  ) AS last_cost_price,
  CAST(sih.ReorderLevel AS INT) AS reorder_level,
  CAST(sih.TargetStockLevel AS INT) AS target_stock_level,
  CAST(ll.lineage_key AS INT) AS lineage_key
FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.stockitemholdings') AS sih
LEFT JOIN latest_stock_item AS si
  ON si.wwi_stock_item_id = sih.StockItemID
  AND si.rn = 1
CROSS JOIN latest_lineage AS ll
WHERE sih._drop = :drop;
