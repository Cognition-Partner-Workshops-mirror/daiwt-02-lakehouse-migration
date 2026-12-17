CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_stock_holding') AS
WITH latest_stock_items AS (
  SELECT wwi_stock_item_id, stock_item_key,
         ROW_NUMBER() OVER (
           PARTITION BY wwi_stock_item_id ORDER BY valid_to DESC, stock_item_key DESC
         ) AS version_rank
  FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_stock_item')
),
holding_lineage AS (
  SELECT MAX(lineage_key) AS lineage_key
  FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.integration_lineage')
  WHERE table_name = 'Stock Holding' AND was_successful
)
SELECT
  CAST(ROW_NUMBER() OVER (ORDER BY h.StockItemID) AS BIGINT) AS stock_holding_key,
  CAST(COALESCE(s.stock_item_key, 0) AS INT) AS stock_item_key,
  CAST(h.QuantityOnHand AS INT) AS quantity_on_hand,
  CAST(h.BinLocation AS STRING) AS bin_location,
  CAST(h.LastStocktakeQuantity AS INT) AS last_stocktake_quantity,
  CAST(CASE WHEN h.LastCostPrice < 0 THEN CEIL(h.LastCostPrice)
            ELSE FLOOR(h.LastCostPrice) END AS DECIMAL(18,2)) AS last_cost_price,
  CAST(h.ReorderLevel AS INT) AS reorder_level,
  CAST(h.TargetStockLevel AS INT) AS target_stock_level,
  CAST(l.lineage_key AS INT) AS lineage_key
FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.stockitemholdings') h
LEFT JOIN latest_stock_items s ON h.StockItemID = s.wwi_stock_item_id AND s.version_rank = 1
CROSS JOIN holding_lineage l
WHERE h._drop = :drop;
