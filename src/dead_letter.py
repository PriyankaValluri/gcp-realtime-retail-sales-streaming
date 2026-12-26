"""Dead-letter handling.

Bad events are not thrown away and they do not crash the pipeline.
They are collected with the raw payload and the rejection reason, so
I can inspect them, count them, and replay them after a fix.
In GCP this maps to the dlq_sales_events BigQuery table.
"""

import json
from collections import Counter
from datetime import datetime, timezone


class DeadLetterQueue:
    def __init__(self):
        self._records = []

    def add(self, raw_event, reason):
        self._records.append(
            {
                "raw_payload": json.dumps(raw_event, sort_keys=True),
                "reason": reason,
                "received_at": datetime.now(timezone.utc).isoformat(),
            }
        )

    def __len__(self):
        return len(self._records)

    def records(self):
        return list(self._records)

    def reason_counts(self):
        """How many events were rejected for each reason."""
        return Counter(r["reason"] for r in self._records)
