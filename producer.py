"""Kafe ödemesi oluştur, örnek hata ekle ve Kafka'ya gönder."""

import argparse
import json
import math
import random
import sys
import time
from datetime import datetime, timezone
from uuid import uuid4

from kafka import KafkaProducer
from kafka.errors import KafkaError


# 1. Ödeme verisi üretimi
# Fiyatlar kuruş cinsindedir; örnek menü gerçek bir işletmeye ait değildir.
MENU = (
    ("Americano", "Kahve", 9000),
    ("Latte", "Kahve", 11000),
    ("Türk Kahvesi", "Kahve", 7500),
    ("Çay", "Çay", 3500),
    ("Cheesecake", "Tatlı", 14500),
    ("Brownie", "Tatlı", 12500),
    ("Limonata", "Soğuk İçecek", 8990),
)


def generate_payment(*, timestamp=None, product=None, rng=None) -> dict[str, str | int | float]:
    """Tek ürün çeşidi içeren, tutarları tutarlı bir ödeme olayı üretir."""
    rng = rng if rng is not None else random
    product_name, category, unit_price_kurus = product if product is not None else rng.choice(MENU)
    quantity = rng.randint(1, 4)
    discount_percent = rng.choice((0, 0, 0, 5, 10))
    subtotal_kurus = unit_price_kurus * quantity
    # Yarım kuruşu yukarı yuvarla; hesap sırasında float kullanma.
    discount_kurus = (subtotal_kurus * discount_percent + 50) // 100

    return {
        "payment_id": str(uuid4()),
        "timestamp": (timestamp if timestamp is not None else datetime.now(timezone.utc)).isoformat(
            timespec="milliseconds"
        ).replace("+00:00", "Z"),
        "register_id": f"KASA-{rng.randint(1, 3):02d}",
        "product_name": product_name,
        "category": category,
        "quantity": quantity,
        "unit_price": unit_price_kurus / 100,
        "discount_amount": discount_kurus / 100,
        "total_amount": (subtotal_kurus - discount_kurus) / 100,
        "currency": "TRY",
        "payment_method": rng.choice(("cash", "card")),
        "status": rng.choices(
            ("successful", "failed", "cancelled"), weights=(92, 5, 3), k=1
        )[0],
    }


# 2. Consumer'a göstermek için kontrollü hata ekleme
FAULTS = (
    "missing_total", "wrong_total", "numeric_strings", "payment_method",
    "negative_quantity", "missing_timestamp",
)


def inject_fault(payment: dict, mode: str | None = None) -> dict:
    result = payment.copy()
    mode = mode or random.choice(FAULTS)
    if mode == "missing_total":
        result.pop("total_amount", None)
    elif mode == "wrong_total":
        result["total_amount"] = 0
    elif mode == "numeric_strings":
        for field in ("quantity", "unit_price", "discount_amount"):
            result[field] = str(result[field]).replace(".", ",")
    elif mode == "payment_method":
        result["payment_method"] = " KART " if result["payment_method"] == "card" else " NAKİT "
    elif mode == "negative_quantity":
        result["quantity"] = -1
    elif mode == "missing_timestamp":
        result.pop("timestamp", None)
    else:
        raise ValueError(f"Bilinmeyen hata türü: {mode}")
    return result


# 3. Kafka bağlantısı, gönderim döngüsü ve komut satırı
def positive_interval(value: str) -> float:
    interval = float(value)
    if not math.isfinite(interval) or interval <= 0:
        raise argparse.ArgumentTypeError("Aralık sıfırdan büyük ve sonlu olmalı.")
    return interval


def non_negative_count(value: str) -> int:
    count = int(value)
    if count < 0:
        raise argparse.ArgumentTypeError("Kayıt sayısı negatif olamaz.")
    return count


def fault_rate(value: str) -> float:
    rate = float(value)
    if not math.isfinite(rate) or not 0 <= rate <= 1:
        raise argparse.ArgumentTypeError("Hata oranı 0 ile 1 arasında olmalı.")
    return rate


def run(args: argparse.Namespace) -> None:
    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap_servers,
        acks="all",
        enable_idempotence=True,
        bootstrap_timeout_ms=5000,
        max_block_ms=10000,
    )
    sent = 0
    try:
        while args.count == 0 or sent < args.count:
            payment = generate_payment()
            if random.random() < args.fault_rate:
                payment = inject_fault(payment)
            payload = json.dumps(payment, ensure_ascii=False, allow_nan=False)
            # Onay gelmeden kaydı gönderilmiş olarak göstermeyiz.
            producer.send(
                args.topic,
                key=payment["payment_id"].encode("utf-8"),
                value=payload.encode("utf-8"),
            ).get(timeout=15)
            sent += 1
            print(payload, flush=True)
            if args.count == 0 or sent < args.count:
                time.sleep(args.interval)
    finally:
        producer.close(timeout=10)

    print(f"{sent} ödeme Kafka'ya gönderildi.", file=sys.stderr)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap-servers", default="127.0.0.1:9092")
    parser.add_argument("--topic", default="cafe.payments")
    parser.add_argument(
        "--fault-rate", type=fault_rate, default=0.10,
        help="Kontrollü hatalı kayıt oranı, 0–1 (varsayılan: 0.10).",
    )
    parser.add_argument(
        "--interval", type=positive_interval, default=0.5,
        help="Ödemeler arasındaki saniye (varsayılan: 0.5).",
    )
    parser.add_argument(
        "--count", type=non_negative_count, default=0,
        help="Gönderilecek kayıt sayısı; 0 sürekli çalışır (varsayılan).",
    )
    args = parser.parse_args()
    try:
        run(args)
    except KeyboardInterrupt:
        print("\nProducer durduruldu.", file=sys.stderr)
    except KafkaError as exc:
        print(f"Kafka hatası: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
