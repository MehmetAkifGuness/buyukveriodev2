"""Kafka'dan oku, ödemeyi kontrol et, Elasticsearch'e yaz, sonra commit et."""

import argparse
import json
import re
import sys
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from uuid import UUID

from elasticsearch import Elasticsearch, ApiError, ConnectionError, ConnectionTimeout
from elasticsearch.helpers import bulk, BulkIndexError
from kafka import KafkaConsumer, OffsetAndMetadata, TopicPartition
from kafka.errors import KafkaError


# 1. Servis bağlantısından bağımsız doğrulama ve düzeltme kuralları
class PaymentValidationError(ValueError):
    pass


def number(value, field: str, maximum: int) -> Decimal:
    if isinstance(value, bool) or not isinstance(value, (str, int, float)):
        raise PaymentValidationError(f"{field}: sayı gerekli")
    try:
        result = Decimal(str(value).strip().replace(",", "."))
    except InvalidOperation as exc:
        raise PaymentValidationError(f"{field}: geçersiz sayı") from exc
    if not result.is_finite() or result < 0 or result > maximum:
        raise PaymentValidationError(f"{field}: geçersiz sayı aralığı")
    return result


def money(value, field: str, maximum: int = 1_000_000_000) -> int:
    amount = number(value, field, maximum)
    if amount != amount.quantize(Decimal("0.01")):
        raise PaymentValidationError(f"{field}: en fazla iki ondalık basamak gerekli")
    return int(amount * 100)


def normalize_payment(raw) -> dict:
    if not isinstance(raw, dict):
        raise PaymentValidationError("Ödeme bir JSON nesnesi olmalı")
    result = {}
    repairs = []

    def put(field, value):
        result[field] = value
        if raw.get(field) != value or isinstance(raw.get(field), bool):
            repairs.append(field)

    def text(field, maximum=120):
        value = raw.get(field)
        if not isinstance(value, str) or not value.strip() or len(value) > maximum:
            raise PaymentValidationError(f"{field}: geçerli metin gerekli")
        return value.strip()

    try:
        put("payment_id", str(UUID(text("payment_id", 36))))
    except ValueError as exc:
        raise PaymentValidationError("payment_id: geçerli UUID gerekli") from exc
    try:
        timestamp = datetime.fromisoformat(text("timestamp", 64))
        if timestamp.tzinfo is None:
            raise ValueError("Saat dilimi eksik")
        put("timestamp", timestamp.astimezone(timezone.utc).isoformat(
            timespec="milliseconds"
        ).replace("+00:00", "Z"))
    except (ValueError, OverflowError) as exc:
        raise PaymentValidationError("timestamp: saat dilimli ISO tarih gerekli") from exc

    register = text("register_id", 20).upper()
    if not re.fullmatch(r"KASA-[0-9]{2}", register):
        raise PaymentValidationError("register_id: KASA-01 biçiminde olmalı")
    put("register_id", register)
    put("product_name", text("product_name"))
    put("category", text("category", 50))
    quantity = number(raw.get("quantity"), "quantity", 1000)
    if quantity < 1 or quantity != quantity.to_integral_value():
        raise PaymentValidationError("quantity: 1–1000 arasında tam sayı gerekli")
    put("quantity", int(quantity))
    price = money(raw.get("unit_price"), "unit_price", 1_000_000)
    if price == 0:
        raise PaymentValidationError("unit_price: sıfırdan büyük olmalı")
    discount = money(raw.get("discount_amount"), "discount_amount")
    subtotal = price * int(quantity)
    if discount > subtotal:
        raise PaymentValidationError("discount_amount: ara toplamı aşamaz")
    put("unit_price", price / 100)
    put("discount_amount", discount / 100)
    # Türetilmiş toplamı güvenilir adet, fiyat ve indirimden yeniden hesapla.
    put("total_amount", (subtotal - discount) / 100)
    currency = text("currency", 3).upper()
    if currency != "TRY":
        raise PaymentValidationError("currency: yalnızca TRY desteklenir")
    put("currency", currency)
    method = text("payment_method", 30).lower().replace("i̇", "i")
    aliases = {"nakit": "cash", "kart": "card", "cash": "cash", "card": "card"}
    if method not in aliases:
        raise PaymentValidationError("payment_method: bilinmeyen ödeme yöntemi")
    put("payment_method", aliases[method])
    status = text("status", 30).lower()
    if status not in ("successful", "failed", "cancelled"):
        raise PaymentValidationError("status: bilinmeyen işlem durumu")
    put("status", status)
    result["quality_status"] = "REPAIRED" if repairs else "CLEAN"
    result["repairs"] = repairs
    return result


# 2. Elasticsearch belgeleri ve Kafka okuma / yazma / commit akışı
ROOT = Path(__file__).resolve().parent


def ensure_indices(client, index: str, rejected_index: str) -> None:
    for name, filename in ((index, "mapping.json"), (rejected_index, "rejected_mapping.json")):
        if client.indices.exists(index=name):
            continue
        definition = json.loads((ROOT / "yardimci" / "es" / filename).read_text(encoding="utf-8"))
        try:
            client.indices.create(index=name, body=definition)
        except ApiError as exc:
            # Eşzamanlı başka bir consumer aynı indeksi oluşturmuş olabilir.
            if not isinstance(exc.body, dict) or exc.body.get("error", {}).get("type") != "resource_already_exists_exception":
                raise


def prepare_record(record, index: str, rejected_index: str):
    payload = record.value if record.value is not None else b""
    try:
        payment = normalize_payment(json.loads(payload))
    except (json.JSONDecodeError, UnicodeDecodeError, PaymentValidationError) as exc:
        return {"_index": rejected_index,
            "_id": f"{record.topic}-{record.partition}-{record.offset}",
            "_source": {
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "source_topic": record.topic,
                "partition": record.partition,
                "offset": record.offset,
                "reason": str(exc),
                "raw_message": payload.decode("utf-8", errors="replace"),
            }}, "REJECTED"
    return {"_index": index, "_id": payment["payment_id"], "_source": payment}, payment["quality_status"]


def process_record(client, record, index: str, rejected_index: str) -> str:
    action, status = prepare_record(record, index, rejected_index)
    client.index(index=action["_index"], id=action["_id"], document=action["_source"])
    return status


def consume_batch(client, consumer, records, index, rejected_index):
    if not records:
        return []
    prepared = [prepare_record(record, index, rejected_index) for record in records]
    # Kısmi başarıda helper hata yükseltir; batch'in hiçbir offset'i commit edilmez.
    bulk(client, [action for action, _ in prepared], chunk_size=500, raise_on_error=True)
    offsets = {}
    for record in records:
        partition = TopicPartition(record.topic, record.partition)
        next_offset = record.offset + 1
        if partition not in offsets or next_offset > offsets[partition].offset:
            offsets[partition] = OffsetAndMetadata(next_offset, "", -1)
    consumer.commit(offsets)
    return [status for _, status in prepared]


def consume_record(client, consumer, record, index, rejected_index):
    action, status = prepare_record(record, index, rejected_index)
    client.index(index=action["_index"], id=action["_id"], document=action["_source"])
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
            max_poll_records=args.batch_size,
        )
        processed = 0
        if args.batch_size == 1:
            # Canlı akış: oku → düzelt → index() → commit.
            for record in consumer:
                status = consume_record(client, consumer, record, args.index, args.rejected_index)
                print(json.dumps({"partition": record.partition, "offset": record.offset,
                                  "quality_status": status}, ensure_ascii=False), flush=True)
                processed += 1
                if args.max_messages and processed >= args.max_messages:
                    break
            return
        # Geçmiş yükleme için isteğe bağlı toplu işleme.
        while args.max_messages == 0 or processed < args.max_messages:
            limit = min(args.batch_size, args.max_messages - processed) if args.max_messages else args.batch_size
            polled = consumer.poll(timeout_ms=1000, max_records=limit)
            records = [record for batch in polled.values() for record in batch]
            statuses = consume_batch(client, consumer, records, args.index, args.rejected_index)
            for record, status in zip(records, statuses):
                processed += 1
                print(json.dumps({"partition": record.partition, "offset": record.offset,
                                  "quality_status": status}, ensure_ascii=False), flush=True)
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
    parser.add_argument("--batch-size", type=int, default=1, help="1: tek tek işleme; geçmiş yüklemede 500")
    args = parser.parse_args()
    if args.max_messages < 0:
        parser.error("--max-messages negatif olamaz")
    if not 1 <= args.batch_size <= 5000:
        parser.error("--batch-size 1–5000 arasında olmalı")
    if args.index == args.rejected_index:
        parser.error("Geçerli ve reddedilen kayıt indeksleri farklı olmalı")
    try:
        run(args)
    except KeyboardInterrupt:
        print("\nConsumer durduruldu.", file=sys.stderr)
    except (KafkaError, ApiError, ConnectionError, ConnectionTimeout, BulkIndexError) as exc:
        print(f"Veri akışı hatası (offset ilerletilmedi): {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
