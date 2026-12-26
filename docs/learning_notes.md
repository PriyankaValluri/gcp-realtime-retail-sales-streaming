# Learning notes

These are my own notes from building this project. I wrote them so I can explain the project in an interview without bluffing.

## Why streaming at all?

A nightly batch job answers "what did we sell yesterday?" A store manager at 11 a.m. asks a different question: "what is selling right now, and is any store unusually quiet?" That second question needs events processed as they happen. That is the whole reason this pipeline exists.

## Ideas I can now explain

**Event time vs processing time.** Every event carries `event_timestamp` (when the sale happened). The pipeline also has a processing time (when it read the event). If a store's network hiccups and events arrive 3 minutes late, grouping by processing time puts those sales in the wrong minute. Grouping by event time is right for reporting, but the pipeline must decide how long to wait for late events before finalizing a window. In Beam, that is the watermark plus allowed lateness.

**Windows.** A 1-minute fixed window means: all events with event time between 10:04:00 and 10:05:00 belong to the 10:04 bucket. My local aggregator does the same thing by truncating the timestamp to the minute. Simple, but it taught me what Beam is doing under the hood.

**At-least-once delivery.** Pub/Sub promises an event will arrive at least once. It might arrive twice. So the pipeline must be idempotent — processing the same `event_id` twice must not change the totals. Locally I keep a set of seen ids. In BigQuery, the data quality queries include a duplicate check so I can catch it if dedup ever fails.

**Dead-letter queue.** Validation failures (missing store, negative quantity, unparseable timestamp) go to a DLQ table with the raw event and the reason. Two benefits: the pipeline keeps running, and I can count and inspect bad data instead of guessing. A rising DLQ count usually means an upstream system changed something.

**Partitioning and clustering.** The fact table is partitioned by the sale date, so queries for "today" only scan today's data. Inside each partition it is clustered by store and category, because almost every question filters on those. This is the main cost/performance lever in BigQuery and it should match the real query patterns.

**Money type.** Prices and revenue are `NUMERIC` in BigQuery, never `FLOAT64`. Floats are for measurements, not money.

## Mistakes I made and fixed

1. First version counted duplicates. Revenue was too high and I only noticed because I knew how many events I generated. Lesson: always reconcile counts — generated vs valid vs stored vs aggregated.
2. First validation only checked that fields existed, not that values made sense. A quantity of -3 passed. Lesson: validate ranges, not just presence.
3. I grouped by arrival time first because it was easier. The numbers looked fine until I added late events on purpose. Lesson: test with ugly data, not just clean data.

## Questions I still have

- How do I pick allowed lateness in practice — 2 minutes? 10? I think it depends on how the business uses the numbers, and I want to try it on a real Dataflow job.
- When is streaming worth the cost vs a micro-batch every 5 minutes? For store sales, micro-batch might honestly be enough. I want to be able to argue both sides.
- How should schema changes be rolled out when old and new event versions are in the topic at the same time?

## How this connects to the GCP certification

This project covers the same ground as the Associate Data Practitioner / Professional Data Engineer topics I am studying: Pub/Sub ingestion, Dataflow windowing, BigQuery table design, and data quality. Building it made the exam concepts concrete — especially watermarks, which I did not really understand until I had to decide where a late event belongs.
