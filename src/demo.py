"""Run the whole flow locally, without GCP.

    python3 -m src.demo
    python3 -m src.demo --events 500 --seed 42

It generates synthetic events (with some broken and duplicated ones),
validates them, routes bad ones to the dead-letter queue, removes
duplicates, aggregates by minute/store/category, and prints a summary.
This is the same logic the Dataflow pipeline runs, just on a laptop.
"""

import argparse

from src.aggregator import MinuteAggregator
from src.dead_letter import DeadLetterQueue
from src.events import generate_events
from src.validation import validate_event


def run(event_count=200, seed=None):
    events = generate_events(count=event_count, seed=seed)
    aggregator = MinuteAggregator()
    dlq = DeadLetterQueue()
    valid = 0

    for event in events:
        cleaned, reason = validate_event(event)
        if cleaned is None:
            dlq.add(event, reason)
            continue
        if aggregator.add(cleaned):
            valid += 1

    print("Generated %d events" % len(events))
    print("Valid events: %d" % valid)
    print("Duplicates removed: %d" % aggregator.duplicates_removed)
    print("Dead-letter events: %d" % len(dlq))
    for reason, count in sorted(dlq.reason_counts().items()):
        print("  rejected: %-40s %d" % (reason, count))

    print("Top minutes by revenue:")
    for row in aggregator.top_by_revenue(limit=5):
        print(
            "  %s store=%s category=%s orders=%d qty=%d revenue=%.2f"
            % (
                row["minute"].strftime("%Y-%m-%dT%H:%M"),
                row["store_id"],
                row["category"],
                row["orders"],
                row["quantity"],
                row["revenue"],
            )
        )
    return aggregator, dlq


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Local retail streaming demo")
    parser.add_argument("--events", type=int, default=200)
    parser.add_argument("--seed", type=int, default=None)
    args = parser.parse_args()
    run(event_count=args.events, seed=args.seed)
