-- BigQuery tables for the retail streaming project.
-- Run this once in the BigQuery console or with bq query.
-- Replace YOUR_PROJECT with your GCP project id.

CREATE SCHEMA IF NOT EXISTS `YOUR_PROJECT.retail_streaming`;

-- One row per valid, deduplicated sale item.
-- Partitioned by sale date: most questions ask about today / a date range.
-- Clustered by store and category: most questions filter on those.
-- Money is NUMERIC, never FLOAT64.
CREATE TABLE IF NOT EXISTS `YOUR_PROJECT.retail_streaming.fact_sales_events` (
  event_id        STRING    NOT NULL,
  store_id        STRING    NOT NULL,
  product_id      STRING    NOT NULL,
  category        STRING    NOT NULL,
  quantity        INT64     NOT NULL,
  unit_price      NUMERIC   NOT NULL,
  revenue         NUMERIC   NOT NULL,
  payment_type    STRING,
  event_timestamp TIMESTAMP NOT NULL,
  ingested_at     TIMESTAMP NOT NULL
)
PARTITION BY DATE(event_timestamp)
CLUSTER BY store_id, category;

-- Rejected events, kept with the raw payload and reason.
-- Nothing is silently dropped; this table is how upstream problems
-- become visible, and raw payloads can be replayed after a fix.
CREATE TABLE IF NOT EXISTS `YOUR_PROJECT.retail_streaming.dlq_sales_events` (
  raw_payload STRING    NOT NULL,
  reason      STRING    NOT NULL,
  received_at TIMESTAMP NOT NULL
)
PARTITION BY DATE(received_at);

-- Small reference tables, loaded in batch because they change slowly.
CREATE TABLE IF NOT EXISTS `YOUR_PROJECT.retail_streaming.dim_store` (
  store_id STRING NOT NULL,
  city     STRING,
  state    STRING
);

CREATE TABLE IF NOT EXISTS `YOUR_PROJECT.retail_streaming.dim_product` (
  product_id   STRING NOT NULL,
  product_name STRING,
  category     STRING
);
