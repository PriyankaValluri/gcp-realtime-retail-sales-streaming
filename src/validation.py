"""Validation and cleaning for sales events.

My rule: an event is either fully valid and cleaned, or it is rejected
with a clear reason and goes to the dead-letter queue. Never half-valid,
never silently fixed in a way that changes the numbers.
"""

from datetime import datetime, timezone

REQUIRED_FIELDS = [
    "event_id",
    "store_id",
    "product_id",
    "category",
    "quantity",
    "unit_price",
    "payment_type",
    "event_timestamp",
]

ALLOWED_PAYMENT_TYPES = {"card", "cash", "mobile"}


def parse_timestamp(value):
    """Parse an ISO 8601 UTC timestamp like 2026-12-26T10:04:31Z.

    Returns a timezone-aware datetime, or None if it cannot be parsed.
    """
    if not isinstance(value, str):
        return None
    try:
        return datetime.strptime(value, "%Y-%m-%dT%H:%M:%SZ").replace(
            tzinfo=timezone.utc
        )
    except ValueError:
        return None


def validate_event(event):
    """Check one event.

    Returns (cleaned_event, None) if valid, or (None, reason) if not.
    The cleaned event has revenue computed and the timestamp parsed.
    """
    if not isinstance(event, dict):
        return None, "event is not a JSON object"

    for field in REQUIRED_FIELDS:
        if field not in event or event[field] in (None, ""):
            return None, "missing field: %s" % field

    quantity = event["quantity"]
    if not isinstance(quantity, int) or isinstance(quantity, bool):
        return None, "quantity is not an integer"
    if quantity <= 0:
        return None, "quantity must be positive"

    unit_price = event["unit_price"]
    if not isinstance(unit_price, (int, float)) or isinstance(unit_price, bool):
        return None, "unit_price is not a number"
    if unit_price < 0:
        return None, "unit_price must not be negative"

    if event["payment_type"] not in ALLOWED_PAYMENT_TYPES:
        return None, "unknown payment_type: %s" % event["payment_type"]

    event_time = parse_timestamp(event["event_timestamp"])
    if event_time is None:
        return None, "unparseable event_timestamp"

    cleaned = dict(event)
    cleaned["event_time"] = event_time
    cleaned["revenue"] = round(quantity * float(unit_price), 2)
    return cleaned, None
