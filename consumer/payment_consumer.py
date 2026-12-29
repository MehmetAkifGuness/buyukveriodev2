"""Ödemeleri doğrula, Elasticsearch'e yaz, ardından Kafka offset'ini ilerlet."""

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

from elasticsearch import Elasticsearch, ApiError, ConnectionError, ConnectionTimeout
from kafka import KafkaConsumer, OffsetAndMetadata, TopicPartition
from kafka.errors import KafkaError

from .payment_validation import normalize_payment, PaymentValidationError


ROOT = Path(__file__).resolve().parents[1]


def ensure_indices(client, index: str, rejected_index: str) -> None:
    for name, filename in ((index, "mapping.json"), (rejected_index, "rejected_mapping.json")):
        if client.indices.exists(index=name):
            continue
        definition = json.loads((ROOT / "es" / filename).read_text(encoding="utf-8"))
        try:
            client.indices.create(index=name, body=definition)
        except ApiError as exc:
            # Eşzamanlı başka bir consumer aynı indeksi oluşturmuş olabilir.
            if not isinstance(exc.body, dict) or exc.body.get("error", {}).get("type") != "resource_already_exists_exception":
                raise


def process_record(client, record, index: str, rejected_index: str) -> str:
    payload = record.value if record.value is not None else b""
    try:
        payment = normalize_payment(json.loads(payload))
    except (json.JSONDecodeError, UnicodeDecodeError, PaymentValidationError) as exc:
        client.index(
            index=rejected_index,
            id=f"{record.topic}-{record.partition}-{record.offset}",
            document={
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "source_topic": record.topic,
                "partition": record.partition,
                "offset": record.offset,
                "reason": str(exc),
                "raw_message": payload.decode("utf-8", errors="replace"),
            },
        )
        return "REJECTED"
    client.index(index=index, id=payment["payment_id"], document=payment)
    return payment["quality_status"]


def consume_record(client, consumer, record, index, rejected_index):
    status = process_record(client, record, index, rejected_index)
    # Yazma başarısızsa bu satıra ulaşılmaz; kayıt yeniden işlenebilir.
    consumer.commit({
        TopicPartition(record.topic, record.partition):
            OffsetAndMetadata(record.offset + 1, "", -1)
    })
    return status


def run(args) -> None:
    client = Elasticsearch(args.es_url, request_timeout=10, max_retries=3, retry_on_timeout=True)
    consumer = None
    try:
        ensure_indices(client, args.index, args.rejected_index)
        consumer = KafkaConsumer(
            args.topic,
            bootstrap_servers=args.bootstrap_servers,
            group_id=args.group,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
            bootstrap_timeout_ms=5000,
            max_poll_records=1,
        )
        processed = 0
        for record in consumer:
            status = consume_record(client, consumer, record, args.index, args.rejected_index)
            processed += 1
            print(json.dumps({"partition": record.partition, "offset": record.offset,
                              "quality_status": status}, ensure_ascii=False), flush=True)
            if args.max_messages and processed >= args.max_messages:
                break
    finally:
        try:
            if consumer is not None:
                consumer.close(autocommit=False)
        finally:
            client.close()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap-servers", default="127.0.0.1:9092")
    parser.add_argument("--topic", default="cafe.payments")
    parser.add_argument("--group", default="cafe-es-indexer-v1")
    parser.add_argument("--es-url", default="http://127.0.0.1:9200")
    parser.add_argument("--index", default="cafe-payments")
    parser.add_argument("--rejected-index", default="cafe-payments-rejected")
    parser.add_argument("--max-messages", type=int, default=0, help="0: sürekli çalış")
    args = parser.parse_args()
    if args.max_messages < 0:
        parser.error("--max-messages negatif olamaz")
    if args.index == args.rejected_index:
        parser.error("Geçerli ve reddedilen kayıt indeksleri farklı olmalı")
    try:
        run(args)
    except KeyboardInterrupt:
        print("\nConsumer durduruldu.", file=sys.stderr)
    except (KafkaError, ApiError, ConnectionError, ConnectionTimeout) as exc:
        print(f"Veri akışı hatası (offset ilerletilmedi): {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
