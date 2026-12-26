"""Apache Beam pipeline for Dataflow: Pub/Sub -> BigQuery.

This is the cloud version of the local demo. Same steps:
validate, route bad events to the dead-letter table, write good
events to the fact table, and compute 1-minute window totals.

I have written this from the Beam/Dataflow documentation and my
notes. I have not run it on a live GCP project yet — that is my
next practice step. The imports are guarded so the local tests
and demo work without apache-beam installed.

Deploy example:
    python3 -m pipeline.beam_pipeline \
      --runner DataflowRunner \
      --project YOUR_PROJECT \
      --region us-central1 \
      --temp_location gs://YOUR_BUCKET/temp \
      --input_topic projects/YOUR_PROJECT/topics/retail-sales-events \
      --output_table YOUR_PROJECT:retail_streaming.fact_sales_events \
      --dlq_table YOUR_PROJECT:retail_streaming.dlq_sales_events
"""

import json
import sys
from datetime import datetime, timezone

try:
    import apache_beam as beam
    from apache_beam.options.pipeline_options import PipelineOptions
    from apache_beam.transforms.window import FixedWindows, TimestampedValue
except ImportError:  # local machine without Beam installed
    beam = None

# Reuse the exact same validation as the local demo, so cloud and
# local behaviour cannot drift apart.
sys.path.insert(0, ".")
from src.validation import validate_event  # noqa: E402


def parse_and_validate(raw_bytes):
    """Beam DoFn logic, kept as a plain function so it is testable.

    Returns ("valid", row) or ("dlq", row).
    """
    try:
        event = json.loads(raw_bytes.decode("utf-8"))
    except (ValueError, UnicodeDecodeError) as exc:
        return "dlq", {
            "raw_payload": raw_bytes.decode("utf-8", errors="replace"),
            "reason": "invalid JSON: %s" % exc,
            "received_at": datetime.now(timezone.utc).isoformat(),
        }

    cleaned, reason = validate_event(event)
    if cleaned is None:
        return "dlq", {
            "raw_payload": json.dumps(event, sort_keys=True),
            "reason": reason,
            "received_at": datetime.now(timezone.utc).isoformat(),
        }

    row = {
        "event_id": cleaned["event_id"],
        "store_id": cleaned["store_id"],
        "product_id": cleaned["product_id"],
        "category": cleaned["category"],
        "quantity": cleaned["quantity"],
        "unit_price": cleaned["unit_price"],
        "revenue": cleaned["revenue"],
        "payment_type": cleaned["payment_type"],
        "event_timestamp": cleaned["event_timestamp"],
        "ingested_at": datetime.now(timezone.utc).isoformat(),
    }
    return "valid", row


def build_pipeline(argv=None):
    if beam is None:
        raise RuntimeError(
            "apache-beam is not installed. Run: pip install -r requirements.txt"
        )

    class RetailOptions(PipelineOptions):
        @classmethod
        def _add_argparse_args(cls, parser):
            parser.add_argument("--input_topic", required=True)
            parser.add_argument("--output_table", required=True)
            parser.add_argument("--dlq_table", required=True)

    options = PipelineOptions(argv, streaming=True)
    retail = options.view_as(RetailOptions)

    class Validate(beam.DoFn):
        def process(self, raw_bytes):
            kind, row = parse_and_validate(raw_bytes)
            if kind == "valid":
                # Timestamp the element with event time so windows
                # group by when the sale happened, not arrival time.
                event_time = datetime.strptime(
                    row["event_timestamp"], "%Y-%m-%dT%H:%M:%SZ"
                ).replace(tzinfo=timezone.utc)
                yield beam.pvalue.TaggedOutput(
                    "valid", TimestampedValue(row, event_time.timestamp())
                )
            else:
                yield beam.pvalue.TaggedOutput("dlq", row)

    with beam.Pipeline(options=options) as pipeline:
        results = (
            pipeline
            | "ReadFromPubSub" >> beam.io.ReadFromPubSub(topic=retail.input_topic)
            | "Validate" >> beam.ParDo(Validate()).with_outputs("valid", "dlq")
        )

        # Good events -> fact table.
        results.valid | "WriteFact" >> beam.io.WriteToBigQuery(
            retail.output_table,
            write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
            create_disposition=beam.io.BigQueryDisposition.CREATE_NEVER,
        )

        # Bad events -> dead-letter table, with reasons. Never dropped.
        results.dlq | "WriteDLQ" >> beam.io.WriteToBigQuery(
            retail.dlq_table,
            write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
            create_disposition=beam.io.BigQueryDisposition.CREATE_NEVER,
        )

        # 1-minute window totals by store and category.
        # allowed_lateness: events up to 2 minutes late still count
        # in their correct minute. Later than that, they are in the
        # fact table but not the streaming mart — the SQL rebuild
        # catches the difference. This trade-off is in my notes.
        (
            results.valid
            | "Window1Min"
            >> beam.WindowInto(FixedWindows(60), allowed_lateness=120)
            | "KeyByStoreCategory"
            >> beam.Map(lambda r: ((r["store_id"], r["category"]), r))
            | "GroupByKey" >> beam.GroupByKey()
            | "SumWindow"
            >> beam.Map(
                lambda kv: {
                    "store_id": kv[0][0],
                    "category": kv[0][1],
                    "orders": len(rows := list(kv[1])),
                    "quantity": sum(r["quantity"] for r in rows),
                    "revenue": round(sum(r["revenue"] for r in rows), 2),
                }
            )
        )
        # Note: in my next iteration I will write these window totals
        # to the minute_sales_mart table with the window start time.
        # For now the mart is rebuilt from the fact table by SQL,
        # which also serves as the cross-check.


if __name__ == "__main__":
    build_pipeline()
