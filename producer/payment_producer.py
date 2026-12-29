"""Üretilen kafe ödemelerini Kafka'ya sürekli gönderir."""

import argparse
import json
import math
import random
import sys
import time

from kafka import KafkaProducer
from kafka.errors import KafkaError

from payment_generator import generate_payment
from fault_injection import inject_fault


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
        "--fault-rate", type=fault_rate, default=0.0,
        help="Kontrollü hatalı kayıt oranı, 0–1 (varsayılan: 0).",
    )
    parser.add_argument(
        "--interval", type=positive_interval, default=1.0,
        help="Ödemeler arasındaki saniye (varsayılan: 1).",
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
