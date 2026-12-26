import json
import unittest

from pipeline.beam_pipeline import parse_and_validate
from src.dead_letter import DeadLetterQueue
from src.events import generate_events
from src.validation import validate_event
from tests.test_validation import good_event


class TestDeadLetter(unittest.TestCase):
    def test_bad_event_is_stored_with_reason(self):
        dlq = DeadLetterQueue()
        event = good_event()
        del event["store_id"]
        cleaned, reason = validate_event(event)
        self.assertIsNone(cleaned)
        dlq.add(event, reason)
        self.assertEqual(len(dlq), 1)
        record = dlq.records()[0]
        self.assertIn("store_id", record["reason"])
        # Raw payload is kept so the event can be replayed after a fix.
        self.assertEqual(json.loads(record["raw_payload"])["event_id"], "evt-abc123")

    def test_reason_counts(self):
        dlq = DeadLetterQueue()
        dlq.add({}, "missing field: store_id")
        dlq.add({}, "missing field: store_id")
        dlq.add({}, "quantity must be positive")
        counts = dlq.reason_counts()
        self.assertEqual(counts["missing field: store_id"], 2)
        self.assertEqual(counts["quantity must be positive"], 1)

    def test_generated_events_split_into_valid_and_dlq(self):
        events = generate_events(count=200, seed=42)
        dlq = DeadLetterQueue()
        valid = 0
        for event in events:
            cleaned, reason = validate_event(event)
            if cleaned is None:
                dlq.add(event, reason)
            else:
                valid += 1
        # Every generated event is accounted for: valid or dead-lettered.
        self.assertEqual(valid + len(dlq), len(events))
        self.assertGreater(len(dlq), 0)  # seed 42 includes broken events


class TestBeamParseLogic(unittest.TestCase):
    """The Beam pipeline's parse/validate step, tested without Beam."""

    def test_valid_event_routes_to_fact(self):
        raw = json.dumps(good_event()).encode("utf-8")
        kind, row = parse_and_validate(raw)
        self.assertEqual(kind, "valid")
        self.assertEqual(row["revenue"], 119.98)
        self.assertEqual(row["store_id"], "DAL-01")

    def test_invalid_event_routes_to_dlq(self):
        event = good_event()
        event["quantity"] = -2
        kind, row = parse_and_validate(json.dumps(event).encode("utf-8"))
        self.assertEqual(kind, "dlq")
        self.assertIn("quantity", row["reason"])

    def test_broken_json_routes_to_dlq(self):
        kind, row = parse_and_validate(b"{not json")
        self.assertEqual(kind, "dlq")
        self.assertIn("invalid JSON", row["reason"])


if __name__ == "__main__":
    unittest.main()
