"""Publish synthetic sales events to Pub/Sub.

Used for practice: generate events locally and send them to the
retail-sales-events topic so the Dataflow pipeline has something
to process. Uses Application Default Credentials — no keys in code.

    gcloud auth application-default login
    python3 -m pipeline.publisher --project YOUR_PROJECT --count 100
"""

import argparse
import json
import sys

sys.path.insert(0, ".")
from src.events import generate_events  # noqa: E402


def publish(project, topic, count, seed=None):
    try:
        from google.cloud import pubsub_v1
    except ImportError:
        raise RuntimeError(
            "google-cloud-pubsub is not installed. "
            "Run: pip install -r requirements.txt"
        )

    publisher = pubsub_v1.PublisherClient()
    topic_path = publisher.topic_path(project, topic)
    events = generate_events(count=count, seed=seed)

    futures = []
    for event in events:
        data = json.dumps(event).encode("utf-8")
        futures.append(publisher.publish(topic_path, data))

    for future in futures:
        future.result()  # raise if publishing failed

    print("Published %d events to %s" % (len(events), topic_path))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Publish test sales events")
    parser.add_argument("--project", required=True)
    parser.add_argument("--topic", default="retail-sales-events")
    parser.add_argument("--count", type=int, default=100)
    parser.add_argument("--seed", type=int, default=None)
    args = parser.parse_args()
    publish(args.project, args.topic, args.count, seed=args.seed)
