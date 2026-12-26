import unittest

from src.validation import parse_timestamp, validate_event


def good_event():
    return {
        "event_id": "evt-abc123",
        "store_id": "DAL-01",
        "product_id": "SKU-1001",
        "category": "Electronics",
        "quantity": 2,
        "unit_price": 59.99,
        "payment_type": "card",
        "event_timestamp": "2026-12-26T10:04:31Z",
    }


class TestValidation(unittest.TestCase):
    def test_valid_event_passes_and_revenue_is_computed(self):
        cleaned, reason = validate_event(good_event())
        self.assertIsNone(reason)
        self.assertEqual(cleaned["revenue"], 119.98)
        self.assertIsNotNone(cleaned["event_time"])

    def test_missing_store_is_rejected(self):
        event = good_event()
        del event["store_id"]
        cleaned, reason = validate_event(event)
        self.assertIsNone(cleaned)
        self.assertIn("store_id", reason)

    def test_negative_quantity_is_rejected(self):
        event = good_event()
        event["quantity"] = -1
        cleaned, reason = validate_event(event)
        self.assertIsNone(cleaned)
        self.assertIn("quantity", reason)

    def test_zero_quantity_is_rejected(self):
        event = good_event()
        event["quantity"] = 0
        cleaned, _ = validate_event(event)
        self.assertIsNone(cleaned)

    def test_negative_price_is_rejected(self):
        event = good_event()
        event["unit_price"] = -5.0
        cleaned, reason = validate_event(event)
        self.assertIsNone(cleaned)
        self.assertIn("unit_price", reason)

    def test_unknown_payment_type_is_rejected(self):
        event = good_event()
        event["payment_type"] = "barter"
        cleaned, reason = validate_event(event)
        self.assertIsNone(cleaned)
        self.assertIn("payment_type", reason)

    def test_bad_timestamp_is_rejected(self):
        event = good_event()
        event["event_timestamp"] = "not-a-timestamp"
        cleaned, reason = validate_event(event)
        self.assertIsNone(cleaned)
        self.assertIn("timestamp", reason)

    def test_non_dict_event_is_rejected(self):
        cleaned, reason = validate_event("hello")
        self.assertIsNone(cleaned)
        self.assertIsNotNone(reason)

    def test_parse_timestamp(self):
        parsed = parse_timestamp("2026-12-26T10:04:31Z")
        self.assertEqual((parsed.hour, parsed.minute, parsed.second), (10, 4, 31))
        self.assertIsNone(parse_timestamp("26-12-2026"))
        self.assertIsNone(parse_timestamp(None))


if __name__ == "__main__":
    unittest.main()
