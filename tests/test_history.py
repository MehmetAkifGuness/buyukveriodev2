import unittest
from datetime import datetime, timedelta
from unittest.mock import Mock, patch

from elasticsearch.helpers import BulkIndexError
from consumer.payment_consumer import consume_batch
from producer.historical_payments import generate_history, TURKEY
from consumer.payment_validation import normalize_payment
from tests.test_payment_consumer import record
from producer.payment_generator import generate_payment
import json


class HistoryTests(unittest.TestCase):
    def test_dates_prices_and_hourly_product_pattern(self):
        stop = datetime(2026, 12, 29, tzinfo=TURKEY)
        payments = list(generate_history(3000, end=stop))
        self.assertEqual(len({p["payment_id"] for p in payments}), 3000)
        morning, afternoon = [], []
        days = set()
        for payment in payments:
            when = datetime.fromisoformat(payment["timestamp"]).astimezone(TURKEY)
            self.assertTrue(stop - timedelta(days=30) <= when < stop)
            self.assertTrue(7 <= when.hour <= 22)
            days.add(when.date())
            self.assertEqual(normalize_payment(payment)["quality_status"], "CLEAN")
            if when.hour < 11:
                morning.append(payment["category"])
            if 14 <= when.hour <= 18:
                afternoon.append(payment["category"])
        self.assertEqual(len(days), 30)
        self.assertGreater(morning.count("Kahve") / len(morning), 0.65)
        self.assertGreater(afternoon.count("Tatlı") / len(afternoon), 0.5)

    def test_invalid_history_parameters(self):
        for kwargs in ({"count": 0}, {"count": 1, "days": 0}, {"count": 1, "end": datetime(2026, 1, 1)}):
            with self.assertRaises(ValueError):
                list(generate_history(**kwargs))

    @patch("consumer.payment_consumer.bulk")
    def test_bulk_partial_failure_never_commits(self, bulk):
        consumer = Mock()
        bulk.side_effect = BulkIndexError("partial failure", [{"index": {"status": 429}}])
        with self.assertRaises(BulkIndexError):
            consume_batch(Mock(), consumer, [record(json.dumps(generate_payment()).encode()), record(b"bad")], "ok", "bad")
        consumer.commit.assert_not_called()

    @patch("consumer.payment_consumer.bulk")
    def test_bulk_commits_each_partition_only_after_all_writes(self, bulk):
        events = []
        bulk.side_effect = lambda *a, **kw: events.append("bulk")
        consumer = Mock()
        consumer.commit.side_effect = lambda *a: events.append("commit")
        first = record(json.dumps(generate_payment()).encode())
        second = record(b"bad")
        second.partition, second.offset = 2, 12
        third = record(b"bad")
        third.offset = 8
        statuses = consume_batch(Mock(), consumer, [first, second, third], "ok", "bad")
        self.assertEqual(events, ["bulk", "commit"])
        self.assertEqual(statuses, ["CLEAN", "REJECTED", "REJECTED"])
        offsets = consumer.commit.call_args.args[0]
        self.assertEqual({tp.partition: value.offset for tp, value in offsets.items()}, {1: 9, 2: 13})

    @patch("consumer.payment_consumer.bulk")
    def test_empty_batch_does_not_write_or_commit(self, bulk):
        consumer = Mock()
        self.assertEqual(consume_batch(Mock(), consumer, [], "ok", "bad"), [])
        bulk.assert_not_called()
        consumer.commit.assert_not_called()
