import unittest
from datetime import datetime, timezone
from decimal import Decimal
from unittest.mock import patch
from uuid import UUID

from producer.payment_generator import generate_payment


class PaymentGeneratorTests(unittest.TestCase):
    def test_generated_payments_are_valid_and_unique(self):
        payment_ids = set()
        for _ in range(500):
            before = datetime.now(timezone.utc)
            payment = generate_payment()
            timestamp = datetime.fromisoformat(payment["timestamp"])
            after = datetime.now(timezone.utc)
            # Üretilen zaman damgası milisaniyeye kırpılır.
            self.assertLessEqual(before.replace(microsecond=0), timestamp)
            self.assertLessEqual(timestamp, after)
            UUID(payment["payment_id"])
            self.assertNotIn(payment["payment_id"], payment_ids)
            payment_ids.add(payment["payment_id"])
            self.assertIn(payment["register_id"], ("KASA-01", "KASA-02", "KASA-03"))
            self.assertIn(payment["payment_method"], ("cash", "card"))
            self.assertIn(payment["status"], ("successful", "failed", "cancelled"))
            self.assertEqual(payment["currency"], "TRY")
            self.assertIn(payment["quantity"], range(1, 5))
            price = Decimal(str(payment["unit_price"]))
            discount = Decimal(str(payment["discount_amount"]))
            total = Decimal(str(payment["total_amount"]))
            self.assertEqual(total, price * payment["quantity"] - discount)
            self.assertGreater(total, 0)
            self.assertGreaterEqual(discount, 0)
            for amount in (price, discount, total):
                self.assertEqual(amount, amount.quantize(Decimal("0.01")))

    @patch("producer.payment_generator.random.randint", return_value=1)
    @patch("producer.payment_generator.random.choice")
    def test_half_kurus_discount_rounds_up(self, choice, randint):
        choice.side_effect = [("Limonata", "Soğuk İçecek", 8990), 5, "cash"]
        payment = generate_payment()
        self.assertEqual(payment["discount_amount"], 4.50)
        self.assertEqual(payment["total_amount"], 85.40)


if __name__ == "__main__":
    unittest.main()
