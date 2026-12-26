"""Local 1-minute window aggregation.

This is my plain-Python version of what the Beam pipeline does with
fixed windows: group valid events by minute (event time), store, and
category, then sum orders, quantity, and revenue.

Writing it locally first helped me understand windowing before I had
to express the same idea in Beam.
"""


def minute_bucket(event_time):
    """Truncate a datetime to its minute, e.g. 10:04:31 -> 10:04:00."""
    return event_time.replace(second=0, microsecond=0)


class MinuteAggregator:
    """Aggregates cleaned events into minute/store/category buckets.

    Also handles deduplication: the same event_id is only counted once,
    because Pub/Sub delivers at least once and duplicates are normal.
    """

    def __init__(self):
        self._buckets = {}
        self._seen_event_ids = set()
        self.duplicates_removed = 0

    def add(self, cleaned_event):
        """Add one cleaned event. Returns True if counted, False if duplicate."""
        event_id = cleaned_event["event_id"]
        if event_id in self._seen_event_ids:
            self.duplicates_removed += 1
            return False
        self._seen_event_ids.add(event_id)

        key = (
            minute_bucket(cleaned_event["event_time"]),
            cleaned_event["store_id"],
            cleaned_event["category"],
        )
        bucket = self._buckets.setdefault(
            key, {"orders": 0, "quantity": 0, "revenue": 0.0}
        )
        bucket["orders"] += 1
        bucket["quantity"] += cleaned_event["quantity"]
        bucket["revenue"] = round(bucket["revenue"] + cleaned_event["revenue"], 2)
        return True

    def results(self):
        """Return aggregated rows sorted by minute, store, category."""
        rows = []
        for (minute, store_id, category), totals in sorted(self._buckets.items()):
            rows.append(
                {
                    "minute": minute,
                    "store_id": store_id,
                    "category": category,
                    "orders": totals["orders"],
                    "quantity": totals["quantity"],
                    "revenue": totals["revenue"],
                }
            )
        return rows

    def top_by_revenue(self, limit=5):
        """Return the highest-revenue buckets, for the demo printout."""
        return sorted(self.results(), key=lambda r: r["revenue"], reverse=True)[:limit]
