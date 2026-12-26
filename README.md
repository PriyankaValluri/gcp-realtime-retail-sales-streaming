# Real-Time Retail Sales Streaming on GCP

Hi, I'm Priyanka. I work as a Data Engineer / Data Analyst, and I'm learning data engineering more deeply by building small projects on my own, with AI help when I get stuck. This is one of those projects.

I picked retail sales because it's easy for me to picture: stores keep selling things all day, and the business wants to know — right now, not tomorrow — how much each store sold in the last few minutes, which categories are moving, and whether something looks wrong. Batch jobs that run once a night can't answer that. So I wanted to learn how a streaming pipeline answers it.

Everything here uses synthetic (made-up) data. The local demo runs on your laptop with plain Python, no GCP account needed. The GCP parts — Pub/Sub, Dataflow, BigQuery — are written as real code and SQL that I can deploy when I practice in the cloud, but I have not run them against a live GCP project yet, and I want to be honest about that.

## What I wanted to learn

- How events move through Pub/Sub into a streaming job, instead of files landing in a folder
- How Apache Beam / Dataflow thinks about time: event time, windows, late data
- Why deduplication matters more in streaming (the same event can arrive twice)
- What to do with bad events instead of crashing the whole pipeline (dead-letter queue)
- How to design a BigQuery table for streaming inserts: partitioning and clustering
- How to test streaming logic locally before touching the cloud

## Architecture

```mermaid
flowchart LR
    A[POS / store systems<br/>sales events] --> B[Pub/Sub topic<br/>retail-sales-events]
    B --> C[Dataflow pipeline<br/>Apache Beam]
    C --> D{Valid event?}
    D -- yes --> E[BigQuery<br/>fact_sales_events]
    D -- no --> F[Dead-letter topic<br/>+ dlq_sales_events table]
    E --> G[Minute sales mart<br/>store x category x minute]
    G --> H[Dashboard /<br/>store operations]
    C --> I[Windowed aggregation<br/>1-minute windows]
    I --> G
```

## How the data flows

1. A sales event is created for every item sold: event id, store, product, category, quantity, price, payment type, and the time it happened.
2. The event is published to a Pub/Sub topic as JSON. Pub/Sub holds the events safely even if the processing job is briefly down.
3. The Dataflow (Apache Beam) pipeline reads events continuously. First it checks each event: required fields present, quantity and price positive, timestamp parseable.
4. Good events go to the BigQuery fact table. Bad events go to a dead-letter table with the reason, so nothing is silently lost and I can look at them later.
5. The same pipeline also groups events into 1-minute windows by store and category, and sums quantity and revenue. That is the "sales right now" view.
6. A BigQuery mart query can rebuild the same minute view from the fact table, which is useful for checking the streaming numbers against the stored data.

## Tech stack

| Piece | What I used | Why |
|---|---|---|
| Messaging | Google Cloud Pub/Sub | Holds events until the pipeline reads them |
| Stream processing | Apache Beam on Dataflow | Windowing, late data, scales on its own |
| Warehouse | BigQuery | Partitioned by day, clustered by store and category |
| Local demo | Python 3 standard library only | So anyone can run it without installing anything |
| Tests | `unittest` | Simple, no extra setup |

## Repo structure

```
gcp-realtime-retail-sales-streaming/
├── README.md
├── config.example.yaml        # settings template, no secrets
├── requirements.txt
├── docs/
│   ├── learning_notes.md      # what I learned, in my own words
│   ├── data_model.md          # tables, fields, partitioning choices
│   └── runbook.md             # what to check when something looks wrong
├── src/
│   ├── events.py              # synthetic sales event generator
│   ├── validation.py          # event checks and cleaning
│   ├── aggregator.py          # local 1-minute window aggregation
│   ├── dead_letter.py         # routing bad events with reasons
│   └── demo.py                # run the whole thing locally
├── pipeline/
│   ├── beam_pipeline.py       # Dataflow pipeline (deploy on GCP)
│   └── publisher.py           # publish events to Pub/Sub
├── sql/
│   ├── 01_create_tables.sql   # BigQuery DDL
│   ├── 02_minute_sales_mart.sql
│   └── 03_data_quality_checks.sql
├── sample_data/
│   └── sales_events.json      # a few example events, including bad ones
└── tests/
    ├── test_validation.py
    ├── test_aggregator.py
    └── test_dead_letter.py
```

## Run the local demo

No installs needed, just Python 3:

```bash
python3 -m src.demo
```

It generates 200 synthetic events (with a few deliberately broken and duplicated ones mixed in, so the total count is a little higher), validates them, sends the bad ones to the dead-letter list, removes duplicates, and prints the top store/category minutes by revenue. Sample output from my run with `--seed 42`:

```
Generated 205 events
Valid events: 192
Duplicates removed: 4
Dead-letter events: 9
  rejected: missing field: store_id                  1
  rejected: missing field: unit_price                3
  rejected: quantity must be positive                3
  rejected: unparseable event_timestamp              2
Top minutes by revenue:
  2026-12-26T19:19 store=AUS-01 category=Electronics orders=4 qty=13 revenue=919.87
  ...
```

The counts stay the same with `--seed 42`; the clock times will show whenever you run it. Without a seed, the data is random each run.

```bash
python3 -m src.demo --events 500 --seed 42
```

## Run the tests

```bash
python3 -m unittest discover -s tests -v
```

## Deploying on GCP (the steps I follow when I practice)

1. Create a GCP project and enable Pub/Sub, Dataflow, and BigQuery APIs.
2. Create the topics:
   ```bash
   gcloud pubsub topics create retail-sales-events
   gcloud pubsub topics create retail-sales-dlq
   ```
3. Create the BigQuery dataset and tables using `sql/01_create_tables.sql`.
4. Copy `config.example.yaml` to `config.yaml` and fill in your project id and names. Never commit real credentials — use Application Default Credentials (`gcloud auth application-default login`).
5. Install the cloud libraries: `pip install -r requirements.txt`
6. Publish some test events: `python3 -m pipeline.publisher --count 100`
7. Launch the Dataflow job:
   ```bash
   python3 -m pipeline.beam_pipeline \
     --runner DataflowRunner \
     --project YOUR_PROJECT \
     --region us-central1 \
     --temp_location gs://YOUR_BUCKET/temp \
     --input_topic projects/YOUR_PROJECT/topics/retail-sales-events \
     --output_table YOUR_PROJECT:retail_streaming.fact_sales_events \
     --dlq_table YOUR_PROJECT:retail_streaming.dlq_sales_events
   ```
8. Query `sql/02_minute_sales_mart.sql` in BigQuery and compare with the dashboard numbers.

I have written these steps from the GCP documentation and my notes; I have not run the Dataflow job on a live project yet. That's my next practice step, and I'll update this README with what actually happened when I do.

## Problems I faced

- **Duplicate events.** My first local run double-counted revenue because I deliberately sent some events twice and my code believed both. Fix: keep a set of seen `event_id`s and drop repeats. In real streaming this is exactly why event ids exist — Pub/Sub delivers at least once, not exactly once.
- **Bad events crashing the job.** One event with a negative quantity made my aggregation produce nonsense instead of an error. Fix: validate first, route failures to the dead-letter list with a reason, keep processing the rest.
- **Which time to group by.** Grouping by arrival time put a late event in the wrong minute. Grouping by the event's own timestamp is correct for sales reporting, but then I had to think about how late is too late. In Beam this is the allowed-lateness setting; locally I just group by event time and note the trade-off in the learning notes.
- **Money as float.** Adding prices as floats gave totals like 412.9299999. I round revenue to 2 decimals at output, and in BigQuery I use `NUMERIC` for money, not `FLOAT64`.

## What I learned

- Streaming is mostly about time and duplicates, not about speed. The hard questions are "which minute does this belong to?" and "have I seen this before?"
- A dead-letter queue is not optional. Bad data will arrive; the only choice is whether you can see it afterwards.
- Testing the logic locally with plain Python first made the Beam code much easier to write, because validation and aggregation were already decided.
- Partitioning by day and clustering by store/category matches how the questions are actually asked: "today, this store, this category."

More detail in [docs/learning_notes.md](docs/learning_notes.md).

## What I'd improve next

- Add dbt models and tests on top of the minute mart
- Add a freshness alert: if no events arrive for 5 minutes during store hours, something is broken
- Handle late events with a watermark and allowed lateness in Beam, and measure how many arrive late
- Add schema versioning so the event format can change without breaking the pipeline
- Build a small Looker Studio dashboard on the minute mart

## About this project

This is a self-learning project. The data is synthetic, the code is mine to explain and defend, and where I used AI help I still made sure I understand every part. If you are learning too, the learning notes might help you.
