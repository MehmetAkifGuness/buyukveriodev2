"""Gerçek Kafka ve Elasticsearch üzerinde kontrollü uçtan uca doğrulama."""

import json
import os
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from elasticsearch import Elasticsearch
from kafka import KafkaProducer

from consumer.payment_validation import normalize_payment, PaymentValidationError
from producer.fault_injection import FAULTS, inject_fault
from producer.payment_generator import generate_payment


ROOT = Path(__file__).resolve().parents[1]


def main():
    (ROOT / "logs").mkdir(exist_ok=True)
    examples = []
    producer = KafkaProducer(bootstrap_servers="127.0.0.1:9092", enable_idempotence=True, acks="all")
    try:
        for mode in ("clean", *FAULTS, "failed", "cancelled"):
            raw = generate_payment()
            raw["status"] = mode if mode in ("failed", "cancelled") else "successful"
            if mode in FAULTS:
                raw = inject_fault(raw, mode)
            metadata = producer.send("cafe.payments", key=raw["payment_id"].encode(),
                                     value=json.dumps(raw, ensure_ascii=False).encode("utf-8")).get(timeout=15)
            example = {"scenario": mode, "raw": raw, "partition": metadata.partition, "offset": metadata.offset}
            try:
                example["expected"] = normalize_payment(raw)
            except PaymentValidationError as exc:
                example["rejection_reason"] = str(exc)
            examples.append(example)
    finally:
        producer.close(timeout=10)
    log_path = ROOT / "logs" / "verification-consumer.log"
    client = Elasticsearch("http://127.0.0.1:9200", request_timeout=10)
    process = None
    try:
        with log_path.open("w", encoding="utf-8") as log:
            process = subprocess.Popen(
                [sys.executable, "-m", "consumer.payment_consumer", "--group", f"cafe-verify-{uuid4().hex}"],
                cwd=ROOT, stdout=log, stderr=log,
                env=os.environ | {"PYTHONIOENCODING": "utf-8"},
            )
            expected_positions = {(item["partition"], item["offset"]) for item in examples}
            deadline = time.monotonic() + 60
            while True:
                if process.poll() is not None:
                    raise RuntimeError(log_path.read_text(encoding="utf-8"))
                lines = log_path.read_text(encoding="utf-8").splitlines()
                committed = set()
                for line in lines:
                    if line.startswith("{"):
                        item = json.loads(line)
                        committed.add((item["partition"], item["offset"]))
                if expected_positions <= committed:
                    break
                if time.monotonic() > deadline:
                    raise RuntimeError("Consumer doğrulaması zaman aşımına uğradı")
                time.sleep(0.25)
            client.indices.refresh(index=["cafe-payments", "cafe-payments-rejected"])
            for item in examples:
                if "expected" in item:
                    saved = client.get(index="cafe-payments", id=item["raw"]["payment_id"])["_source"]
                    assert saved == item["expected"], item["scenario"]
                else:
                    identifier = f"cafe.payments-{item['partition']}-{item['offset']}"
                    saved = client.get(index="cafe-payments-rejected", id=identifier)["_source"]
                    assert saved["reason"] == item["rejection_reason"], saved
                item["stored"] = saved
            # Aynı işlem yeniden indekslendiğinde belge sayısı artmamalı.
            first = examples[0]["expected"]
            scope = {"term": {"payment_id": first["payment_id"]}}
            counts_before = client.count(index="cafe-payments", query=scope)["count"]
            assert counts_before == 1
            client.index(index="cafe-payments", id=first["payment_id"], document=first, refresh="wait_for")
            assert client.count(index="cafe-payments", query=scope)["count"] == counts_before
            output = {"verified_at": datetime.now(timezone.utc).isoformat(), "passed": True,
                      "scenarios": len(examples), "idempotent_replay": True, "examples": examples}
            path = ROOT / "docs" / "validation-examples.json"
            path.parent.mkdir(exist_ok=True)
            path.write_text(json.dumps(output, ensure_ascii=False, indent=2), encoding="utf-8")
            print(f"PASS: {len(examples)} gerçek akış senaryosu ve mükerrer kayıt kontrolü.")
    finally:
        if process is not None and process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
        client.close()


if __name__ == "__main__":
    main()
