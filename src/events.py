"""Synthetic retail sales events.

I generate fake sales events so I can practice streaming without real
store data. A small share of events are deliberately broken or duplicated,
because real streams are never clean and I want the pipeline to prove it
can handle that.
"""

import random
import uuid
from datetime import datetime, timedelta, timezone

STORES = ["DAL-01", "DAL-02", "HOU-01", "AUS-01", "FTW-01"]

PRODUCTS = [
    ("SKU-1001", "Electronics", 59.99),
    ("SKU-1002", "Electronics", 129.99),
    ("SKU-2001", "Grocery", 4.49),
    ("SKU-2002", "Grocery", 12.99),
    ("SKU-3001", "Apparel", 39.99),
    ("SKU-3002", "Apparel", 74.50),
    ("SKU-4001", "Home", 24.99),
    ("SKU-5001", "Toys", 19.99),
]

PAYMENT_TYPES = ["card", "cash", "mobile"]


def make_event(rng, base_time):
    """Create one valid sales event."""
    product_id, category, price = rng.choice(PRODUCTS)
    event_time = base_time + timedelta(seconds=rng.randint(0, 600))
    return {
        "event_id": "evt-" + uuid.UUID(int=rng.getrandbits(128)).hex[:10],
        "store_id": rng.choice(STORES),
        "product_id": product_id,
        "category": category,
        "quantity": rng.randint(1, 4),
        "unit_price": price,
        "payment_type": rng.choice(PAYMENT_TYPES),
        "event_timestamp": event_time.strftime("%Y-%m-%dT%H:%M:%SZ"),
    }


def break_event(event, rng):
    """Damage an event in one realistic way, like upstream systems do."""
    broken = dict(event)
    problem = rng.choice(
        ["missing_store", "negative_quantity", "bad_timestamp", "missing_price"]
    )
    if problem == "missing_store":
        broken.pop("store_id", None)
    elif problem == "negative_quantity":
        broken["quantity"] = -abs(broken["quantity"])
    elif problem == "bad_timestamp":
        broken["event_timestamp"] = "not-a-timestamp"
    elif problem == "missing_price":
        broken.pop("unit_price", None)
    return broken


def generate_events(count=200, seed=None, base_time=None,
                    bad_rate=0.06, duplicate_rate=0.03):
    """Generate a list of events, including some bad and duplicate ones.

    bad_rate: share of events that are deliberately broken.
    duplicate_rate: share of events repeated exactly (same event_id),
    which is what at-least-once delivery looks like in real life.
    """
    rng = random.Random(seed)
    if base_time is None:
        base_time = datetime.now(timezone.utc).replace(second=0, microsecond=0)

    events = []
    for _ in range(count):
        event = make_event(rng, base_time)
        if rng.random() < bad_rate:
            event = break_event(event, rng)
        events.append(event)
        if rng.random() < duplicate_rate:
            events.append(dict(event))  # exact repeat, same event_id

    rng.shuffle(events)  # events do not arrive in perfect order
    return events
