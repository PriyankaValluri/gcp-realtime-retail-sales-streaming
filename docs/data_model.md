# Data model

## Event format (what arrives on Pub/Sub)

One JSON object per item sold:

```json
{
  "event_id": "evt-9f2c1a",
  "store_id": "DAL-01",
  "product_id": "SKU-1001",
  "category": "Electronics",
  "quantity": 2,
  "unit_price": 59.99,
  "payment_type": "card",
  "event_timestamp": "2026-12-26T10:04:31Z"
}
```

| Field | Type | Notes |
|---|---|---|
| event_id | string | Unique per sale item. Used for deduplication. |
| store_id | string | Store code, e.g. DAL-01. |
| product_id | string | SKU. |
| category | string | Electronics, Grocery, Apparel, Home, Toys. |
| quantity | int | Must be > 0. |
| unit_price | number | Must be >= 0. Stored as NUMERIC in BigQuery. |
| payment_type | string | card, cash, or mobile. |
| event_timestamp | string (ISO 8601, UTC) | When the sale happened. Windows use this, not arrival time. |

Revenue for an event is `quantity * unit_price`. I compute it in the pipeline and store it, so every report uses the same definition.

## BigQuery tables

Dataset: `retail_streaming`

### fact_sales_events
One row per valid, deduplicated sale item.
- Partitioned by `DATE(event_timestamp)` — most queries ask about today or a date range.
- Clustered by `store_id, category` — most queries filter on store and category.
- Columns: event_id, store_id, product_id, category, quantity, unit_price (NUMERIC), revenue (NUMERIC), payment_type, event_timestamp (TIMESTAMP), ingested_at (TIMESTAMP).

### dlq_sales_events
One row per rejected event: raw payload (STRING), rejection reason, received_at. Nothing is thrown away; this table is how I notice upstream problems.

### dim_store, dim_product
Small reference tables so reports can show store city and product name instead of codes. Loaded as batch, not streamed — they change slowly.

### minute_sales_mart (view or scheduled table)
Aggregated from the fact table: one row per minute × store × category with orders, quantity, revenue. This is what a dashboard reads. The SQL is in `sql/02_minute_sales_mart.sql`. The streaming pipeline computes the same aggregation in Beam; having both lets me cross-check.

## Why these choices

- **Fact at item level, not order level:** category reporting needs item detail. I can always roll up; I cannot split an order total back into categories.
- **Revenue stored, not just computed in queries:** one definition, no drift between reports.
- **ingested_at kept separately:** the gap between event_timestamp and ingested_at is my lateness measure. If it grows, something upstream is struggling.
- **DLQ keeps the raw payload:** if I fix a validation bug, I can replay the raw events instead of asking stores to resend.
