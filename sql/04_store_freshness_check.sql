-- Store freshness check: flag stores with no events in the last 10 minutes.
-- Run on a schedule (for example every 5 minutes) during store hours.
-- Replace `project.dataset` with the real BigQuery project and dataset.

WITH expected_stores AS (
  SELECT store_id, store_name, region
  FROM `project.dataset.dim_store`
  WHERE is_active = TRUE
),
last_event AS (
  SELECT
    store_id,
    MAX(event_timestamp) AS last_event_at
  FROM `project.dataset.fact_sales_events`
  WHERE DATE(event_timestamp) = CURRENT_DATE()
  GROUP BY store_id
)
SELECT
  s.store_id,
  s.store_name,
  s.region,
  l.last_event_at,
  TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), l.last_event_at, MINUTE) AS minutes_since_last_event,
  CASE
    WHEN l.last_event_at IS NULL THEN 'NO_EVENTS_TODAY'
    WHEN TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), l.last_event_at, MINUTE) > 10 THEN 'STALE'
    ELSE 'OK'
  END AS freshness_status
FROM expected_stores s
LEFT JOIN last_event l USING (store_id)
ORDER BY minutes_since_last_event DESC;
