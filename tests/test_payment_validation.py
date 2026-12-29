import unittest
from copy import deepcopy

from consumer.payment_validation import normalize_payment, PaymentValidationError
from producer.fault_injection import FAULTS, inject_fault
from producer.payment_generator import generate_payment


class PaymentValidationTests(unittest.TestCase):
    def setUp(self):
        self.payment = generate_payment()

    def test_valid_payment_stays_clean(self):
        normalized = normalize_payment(self.payment)
        self.assertEqual(normalized["quality_status"], "CLEAN")
        self.assertEqual(normalized["repairs"], [])
        self.assertEqual({key: normalized[key] for key in self.payment}, self.payment)

    def test_all_faults_are_repaired_or_rejected_without_mutating_original(self):
        original = deepcopy(self.payment)
        for mode in FAULTS:
            with self.subTest(mode=mode):
                faulty = inject_fault(self.payment, mode)
                if mode in ("negative_quantity", "missing_timestamp"):
                    with self.assertRaises(PaymentValidationError):
                        normalize_payment(faulty)
                else:
                    repaired = normalize_payment(faulty)
                    self.assertEqual(repaired["quality_status"], "REPAIRED")
                    self.assertTrue(repaired["repairs"])
                    for key, value in original.items():
                        self.assertEqual(repaired[key], value, key)
        self.assertEqual(self.payment, original)

    def test_invalid_authoritative_fields_are_rejected(self):
        cases = (
            ("quantity", True), ("quantity", 1.5), ("quantity", 0),
            ("quantity", "NaN"), ("quantity", 1001),
            ("unit_price", float("inf")), ("unit_price", "NaN"),
            ("unit_price", 1.001), ("unit_price", -1),
            ("unit_price", "1.00000000000000000000000000001"),
            ("unit_price", "1e-1000000"),
            ("discount_amount", 1_000_000), ("discount_amount", None),
            ("payment_method", "unknown"), ("status", "unknown"),
            ("timestamp", "2026-12-29T12:00:00"),
            ("payment_id", "invalid"), ("currency", "USD"),
        )
        for field, value in cases:
            with self.subTest(field=field, value=value):
                with self.assertRaises(PaymentValidationError):
                    normalize_payment(self.payment | {field: value})

    def test_non_objects_are_rejected(self):
        for raw in (None, [], "text", 123):
            with self.assertRaises(PaymentValidationError):
                normalize_payment(raw)

    def test_timezone_normalized_and_unknown_fields_not_indexed(self):
        normalized = normalize_payment(self.payment | {
            "timestamp": "2026-12-29T15:00:00+03:00", "unexpected": "drop"
        })
        self.assertEqual(normalized["timestamp"], "2026-12-29T12:00:00.000Z")
        self.assertNotIn("unexpected", normalized)

    def test_failed_payment_status_and_value_preserved(self):
        normalized = normalize_payment(self.payment | {"status": "failed"})
        self.assertEqual(normalized["status"], "failed")
        self.assertEqual(normalized["total_amount"], self.payment["total_amount"])

    def test_boolean_derived_total_is_repaired_even_when_zero(self):
        raw = self.payment | {"quantity": 1, "unit_price": 100,
                              "discount_amount": 100, "total_amount": False}
        normalized = normalize_payment(raw)
        self.assertEqual(normalized["total_amount"], 0)
        self.assertEqual(normalized["quality_status"], "REPAIRED")
        self.assertIn("total_amount", normalized["repairs"])


if __name__ == "__main__":
    unittest.main()
