import json
import unittest
from types import SimpleNamespace
from unittest.mock import Mock

from consumer.payment_consumer import consume_record, process_record
from producer.payment_generator import generate_payment


def record(value):
    return SimpleNamespace(topic="cafe.payments", partition=1, offset=7, value=value)


class PaymentConsumerTests(unittest.TestCase):
    def test_commit_happens_after_successful_write(self):
        events = []
        client, consumer = Mock(), Mock()
        client.index.side_effect = lambda **kw: events.append("write")
        consumer.commit.side_effect = lambda offsets: events.append("commit")
        payment = generate_payment()
        result = consume_record(client, consumer, record(json.dumps(payment).encode()), "ok", "bad")
        self.assertEqual(result, "CLEAN")
        self.assertEqual(events, ["write", "commit"])
        self.assertEqual(client.index.call_args.kwargs["id"], payment["payment_id"])
        offsets = consumer.commit.call_args.args[0]
        self.assertEqual(next(iter(offsets.values())).offset, 8)

    def test_write_failure_does_not_commit(self):
        for payload in (json.dumps(generate_payment()).encode(), b"invalid-json"):
            client, consumer = Mock(), Mock()
            client.index.side_effect = RuntimeError("unavailable")
            with self.assertRaises(RuntimeError):
                consume_record(client, consumer, record(payload), "ok", "bad")
            consumer.commit.assert_not_called()

    def test_bad_json_invalid_utf8_and_tombstones_are_durably_rejected(self):
        for payload in (b"invalid-json", b"\xff", b"[]", None):
            client, consumer = Mock(), Mock()
            self.assertEqual(consume_record(client, consumer, record(payload), "ok", "bad"), "REJECTED")
            self.assertEqual(client.index.call_args.kwargs["index"], "bad")
            self.assertEqual(client.index.call_args.kwargs["id"], "cafe.payments-1-7")
            consumer.commit.assert_called_once()

    def test_replay_uses_the_same_document_id(self):
        client = Mock()
        item = record(json.dumps(generate_payment()).encode())
        process_record(client, item, "ok", "bad")
        process_record(client, item, "ok", "bad")
        self.assertEqual(client.index.call_args_list[0].kwargs["id"],
                         client.index.call_args_list[1].kwargs["id"])


if __name__ == "__main__":
    unittest.main()
