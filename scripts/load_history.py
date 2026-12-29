"""Geçmiş ödemeleri Kafka → toplu consumer → Elasticsearch hattından yükler."""

import argparse
import json
import math
import os
import random
import subprocess
import sys
import time
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

from elasticsearch import Elasticsearch
from kafka import KafkaAdminClient, KafkaProducer

from consumer.payment_consumer import ensure_indices
from consumer.payment_validation import normalize_payment, PaymentValidationError
from producer.fault_injection import inject_fault, FAULTS
from producer.historical_payments import generate_history, TURKEY


ROOT = Path(__file__).resolve().parents[1]


def publish(args, topic, stop, process):
    rng = random.Random(args.seed + 1)
    producer = KafkaProducer(bootstrap_servers="127.0.0.1:9092", acks="all",
                             enable_idempotence=True, linger_ms=10, batch_size=65536,
                             bootstrap_timeout_ms=10000, max_block_ms=15000)
    expected, pending = [], []
    counts = Counter()

    def acknowledge():
        for future, payment_id, status in pending:
            metadata = future.get(timeout=30)
            identifier = (f"{topic}-{metadata.partition}-{metadata.offset}"
                          if status == "REJECTED" else payment_id)
            expected.append({"_index": "cafe-payments-rejected" if status == "REJECTED" else "cafe-payments",
                             "_id": identifier, "quality": status})
            counts[status] += 1
        pending.clear()
        if len(expected) % 5000 == 0 or len(expected) == args.count:
            print(f"Kafka onaylı: {len(expected):,}/{args.count:,}", flush=True)

    try:
        for payment in generate_history(args.count, days=args.days, end=stop, seed=args.seed):
            if process.poll() is not None:
                raise RuntimeError("Consumer erken durdu; yükleme günlüklerini inceleyin")
            if rng.random() < args.fault_rate:
                payment = inject_fault(payment, rng.choice(FAULTS))
            try:
                quality = normalize_payment(payment)["quality_status"]
            except PaymentValidationError:
                quality = "REJECTED"
            future = producer.send(topic, key=payment["payment_id"].encode("utf-8"),
                value=json.dumps(payment, ensure_ascii=False, allow_nan=False).encode("utf-8"))
            pending.append((future, payment["payment_id"], quality))
            if len(pending) >= args.batch_size:
                acknowledge()
        if pending:
            acknowledge()
    finally:
        producer.close(timeout=30)
    return expected, dict(counts)


def verify(client, expected, batch_size):
    counts = Counter()
    client.indices.refresh(index=["cafe-payments", "cafe-payments-rejected"])
    for start in range(0, len(expected), batch_size):
        batch = expected[start:start + batch_size]
        result = client.mget(body={"docs": [{"_index": item["_index"], "_id": item["_id"]} for item in batch]},
            filter_path="docs._id,docs._index,docs.found,docs._source.quality_status")
        if len(result["docs"]) != len(batch):
            raise RuntimeError("Belge doğrulamasında eksik yanıt")
        for document, item in zip(result["docs"], batch):
            if not document.get("found") or document["_id"] != item["_id"] or document["_index"] != item["_index"]:
                raise RuntimeError(f"Beklenen belge bulunamadı: {item['_id']}")
            if item["quality"] != "REJECTED" and document["_source"]["quality_status"] != item["quality"]:
                raise RuntimeError(f"Kalite durumu eşleşmiyor: {item['_id']}")
            counts[item["quality"]] += 1
    return dict(counts)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--count", type=int, default=100000)
    parser.add_argument("--days", type=int, default=30)
    parser.add_argument("--batch-size", type=int, default=500)
    parser.add_argument("--fault-rate", type=float, default=0.12)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--output", type=Path, default=ROOT / "docs" / "historical-load.json")
    args = parser.parse_args()
    if args.count < 1 or not 1 <= args.days <= 3650 or not 1 <= args.batch_size <= 5000:
        parser.error("Pozitif count, 1–3650 gün ve 1–5000 batch-size gerekli")
    if not math.isfinite(args.fault_rate) or not 0 <= args.fault_rate <= 1:
        parser.error("fault-rate 0–1 arasında olmalı")
    if args.output.exists():
        parser.error("Bu rapor zaten var. Yeniden veri eklemek için farklı --output kullanın.")
    run_id = uuid4().hex
    topic, group = f"cafe.history.{run_id}", f"cafe-history-{run_id}"
    stop = datetime.now(TURKEY).replace(hour=0, minute=0, second=0, microsecond=0)
    report = {"status": "loading", "run_id": run_id, "topic": topic, "group": group,
              "requested": args.count, "days": args.days, "seed": args.seed, "fault_rate": args.fault_rate,
              "window_start": (stop - timedelta(days=args.days)).isoformat(),
              "window_end_exclusive": stop.isoformat(), "simulated_history": True,
              "started_at": datetime.now(timezone.utc).isoformat()}
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("x", encoding="utf-8") as output:
        json.dump(report, output, ensure_ascii=False, indent=2)
    (ROOT / "logs").mkdir(exist_ok=True)
    client, process = None, None
    started = time.monotonic()
    try:
        client = Elasticsearch("http://127.0.0.1:9200", request_timeout=30)
        ensure_indices(client, "cafe-payments", "cafe-payments-rejected")
        admin = KafkaAdminClient(bootstrap_servers="127.0.0.1:9092", bootstrap_timeout_ms=10000)
        try:
            admin.create_topics({topic: {"num_partitions": 3, "replication_factor": 1}}, wait_for_metadata=True)
        finally:
            admin.close()
        with (ROOT / "logs" / f"history-{run_id}.jsonl").open("w", encoding="utf-8") as log, \
             (ROOT / "logs" / f"history-{run_id}-errors.log").open("w", encoding="utf-8") as errors:
            process = subprocess.Popen([sys.executable, "-m", "consumer.payment_consumer",
                "--topic", topic, "--group", group, "--max-messages", str(args.count),
                "--batch-size", str(args.batch_size)], cwd=ROOT, stdout=log, stderr=errors,
                env=os.environ | {"PYTHONIOENCODING": "utf-8"})
            expected, counts = publish(args, topic, stop, process)
            report["kafka_acknowledged"] = len(expected)
            report["expected_quality"] = counts
            print("Consumer'ın kalan kayıtları işlemesi bekleniyor...", flush=True)
            if process.wait(timeout=600) != 0:
                raise RuntimeError("Consumer hata verdi; yükleme günlüklerini inceleyin")
            # Her kayıt için commit sonrası yazılmış bir günlük satırı olmalı.
            with (ROOT / "logs" / f"history-{run_id}.jsonl").open(encoding="utf-8") as committed_log:
                committed = sum(1 for _ in committed_log)
            if committed != args.count:
                raise RuntimeError(f"Beklenen {args.count}, commit edilen {committed}")
            actual = verify(client, expected, args.batch_size)
            if actual != counts:
                raise RuntimeError("İndekslenen kalite dağılımı beklenenle eşleşmiyor")
            report.update(status="completed", verified_documents=sum(actual.values()), actual_quality=actual,
                          committed_messages=committed, completed_at=datetime.now(timezone.utc).isoformat())
    except BaseException as exc:
        report.update(status="failed", error=str(exc))
        raise
    finally:
        if process is not None and process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
        if client is not None:
            client.close()
        report["elapsed_seconds"] = round(time.monotonic() - started, 2)
        args.output.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)


if __name__ == "__main__":
    main()
