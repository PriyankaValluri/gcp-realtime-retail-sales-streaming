import unittest

from src.aggregator import MinuteAggregator, minute_bucket
from src.validation import validate_event
from tests.test_validation import good_event


def cleaned(**overrides):
    event = good_event()
    event.update(overrides)
    result, reason = validate_event(event)
    assert result is not None, reason
    return result


class TestAggregator(unittest.TestCase):
    def test_minute_bucket_truncates_seconds(self):
        event = cleaned()
        bucket = minute_bucket(event["event_time"])
        self.assertEqual((bucket.hour, bucket.minute, bucket.second), (10, 4, 0))

    def test_events_in_same_minute_are_summed(self):
        agg = MinuteAggregator()
        agg.add(cleaned(event_id="evt-1"))
        agg.add(cleaned(event_id="evt-2", event_timestamp="2026-12-26T10:04:59Z"))
        rows = agg.results()
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["orders"], 2)
        self.assertEqual(rows[0]["quantity"], 4)
        self.assertEqual(rows[0]["revenue"], 239.96)

    def test_different_minutes_are_separate_buckets(self):
        agg = MinuteAggregator()
        agg.add(cleaned(event_id="evt-1"))
        agg.add(cleaned(event_id="evt-2", event_timestamp="2026-12-26T10:05:01Z"))
        self.assertEqual(len(agg.results()), 2)

    def test_different_stores_are_separate_buckets(self):
        agg = MinuteAggregator()
        agg.add(cleaned(event_id="evt-1"))
        agg.add(cleaned(event_id="evt-2", store_id="HOU-01"))
        self.assertEqual(len(agg.results()), 2)

    def test_duplicate_event_id_is_counted_once(self):
        agg = MinuteAggregator()
        self.assertTrue(agg.add(cleaned(event_id="evt-1")))
        self.assertFalse(agg.add(cleaned(event_id="evt-1")))
        self.assertEqual(agg.duplicates_removed, 1)
        rows = agg.results()
        self.assertEqual(rows[0]["orders"], 1)
        self.assertEqual(rows[0]["revenue"], 119.98)

    def test_late_event_lands_in_its_event_minute(self):
        # An event that happened at 10:04 belongs to the 10:04 bucket
        # even if it is processed after 10:05 events.
        agg = MinuteAggregator()
        agg.add(cleaned(event_id="evt-late", event_timestamp="2026-12-26T10:05:10Z"))
        agg.add(cleaned(event_id="evt-early", event_timestamp="2026-12-26T10:04:50Z"))
        minutes = [r["minute"].minute for r in agg.results()]
        self.assertEqual(minutes, [4, 5])

    def test_top_by_revenue_orders_descending(self):
        agg = MinuteAggregator()
        agg.add(cleaned(event_id="evt-1", store_id="DAL-01"))
        agg.add(cleaned(event_id="evt-2", store_id="HOU-01", quantity=10))
        top = agg.top_by_revenue(limit=1)
        self.assertEqual(top[0]["store_id"], "HOU-01")


if __name__ == "__main__":
    unittest.main()
