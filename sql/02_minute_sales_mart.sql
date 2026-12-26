-- Minute sales mart: one row per minute x store x category.
-- This rebuilds the same aggregation the streaming pipeline computes,
-- directly from the fact table. Having both lets me cross-check the
-- streaming numbers. A dashboard would read this, not the fact table.

CREATE OR REPLACE TABLE `YOUR_PROJECT.retail_streaming.minute_sales_mart`
PARTITION BY DATE(sales_minute)
CLUSTER BY store_id, category
AS
SELECT
  TIMESTAMP_TRUNC(event_timestamp, MINUTE) AS sales_minute,
  store_id,
  category,
  COUNT(*)        AS orders,
  SUM(quantity)   AS quantity,
  SUM(revenue)    AS revenue
FROM `YOUR_PROJECT.retail_streaming.fact_sales_events`
WHERE DATE(event_timestamp) = CURRENT_DATE()
GROUP BY sales_minute, store_id, category;

-- Example question the mart answers quickly:
-- "Top 5 store/category minutes by revenue in the last hour"
-- SELECT *
-- FROM `YOUR_PROJECT.retail_streaming.minute_sales_mart`
-- WHERE sales_minute >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 HOUR)
-- ORDER BY revenue DESC
-- LIMIT 5;
