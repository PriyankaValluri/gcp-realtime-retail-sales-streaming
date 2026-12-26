# Runbook

What I check when the numbers look wrong. Written for myself, in the order I would actually check.

## "The dashboard shows no sales for the last 10 minutes"

1. Are events being published? Check the Pub/Sub topic metrics (publish rate). If publish rate is zero during store hours, the problem is upstream (store systems), not the pipeline.
2. Is the Dataflow job running? Check job status and system lag. If the job is down or lagging, events are safe in Pub/Sub and will process when it recovers.
3. Are events landing in BigQuery? Run the freshness check in `sql/03_data_quality_checks.sql` — it shows minutes since the last event per store.
4. Are events being rejected? Check DLQ count by reason for the last hour. A sudden spike in one reason usually means an upstream format change.

## "Revenue looks too high"

1. Check for duplicates: the duplicate check query counts event_ids that appear more than once in the fact table.
2. Check whether a store resent a batch (same event_ids, new ingested_at).
3. Compare the streaming minute mart against the SQL rebuild from the fact table. If they disagree, trust the fact table and investigate the streaming aggregation.

## "Revenue looks too low"

1. Check the DLQ — valid sales may be rejected by a validation rule that is too strict (for example a new category name I did not allow).
2. Check lateness: events arriving after the window closed may be dropped from the streaming mart but present in the fact table. The lateness query shows the distribution of ingested_at minus event_timestamp.
3. Check whether some stores are simply not sending (freshness check per store).

## "DLQ count suddenly spiked"

1. Group DLQ by reason. One dominant reason = one upstream change.
2. Read a few raw payloads. Usually obvious: renamed field, new payment type, timestamp format change.
3. Fix validation or ask upstream to fix, then replay the raw payloads from the DLQ table.

## Regular checks I would schedule

- Freshness per store, every 5 minutes during store hours
- DLQ rate (rejected / total) hourly; alert if above 1%
- Duplicate event_id check daily
- Reconciliation: events published vs rows in fact + DLQ, daily
