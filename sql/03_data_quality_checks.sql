-- Data quality checks. Each query should return zero problems
-- (or a number I can explain). These match the runbook.

-- 1. Freshness: minutes since the last event, per store.
--    During store hours, a store silent for 10+ minutes is a problem.
SELECT
  store_id,
  MAX(event_timestamp) AS last_event_at,
  TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), MAX(event_timestamp), MINUTE)
    AS minutes_since_last_event
FROM `YOUR_PROJECT.retail_streaming.fact_sales_events`
WHERE DATE(event_timestamp) = CURRENT_DATE()
GROUP BY store_id
ORDER BY minutes_since_last_event DESC;

-- 2. Duplicates: event_ids stored more than once.
--    Dedup should prevent this; if rows appear, dedup failed somewhere.
SELECT event_id, COUNT(*) AS copies
FROM `YOUR_PROJECT.retail_streaming.fact_sales_events`
WHERE DATE(event_timestamp) = CURRENT_DATE()
GROUP BY event_id
HAVING copies > 1;

-- 3. DLQ rate by reason, last hour.
--    A spike in one reason usually means an upstream format change.
SELECT reason, COUNT(*) AS rejected
FROM `YOUR_PROJECT.retail_streaming.dlq_sales_events`
WHERE received_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 HOUR)
GROUP BY reason
ORDER BY rejected DESC;

-- 4. Lateness: how late events arrive (ingested minus event time).
--    This tells me whether my allowed-lateness setting is realistic.
SELECT
  APPROX_QUANTILES(
    TIMESTAMP_DIFF(ingested_at, event_timestamp, SECOND), 100
  )[OFFSET(50)] AS median_lateness_seconds,
  APPROX_QUANTILES(
    TIMESTAMP_DIFF(ingested_at, event_timestamp, SECOND), 100
  )[OFFSET(95)] AS p95_lateness_seconds
FROM `YOUR_PROJECT.retail_streaming.fact_sales_events`
WHERE DATE(event_timestamp) = CURRENT_DATE();

-- 5. Sanity: no negative quantity or revenue should ever be stored.
SELECT COUNT(*) AS bad_rows
FROM `YOUR_PROJECT.retail_streaming.fact_sales_events`
WHERE quantity <= 0 OR revenue < 0;
