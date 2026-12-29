"""Producer ve consumer'ı birlikte çalıştırır; çıktılar logs/ altındadır."""

import argparse
import math
import os
import subprocess
import sys
import time
from contextlib import ExitStack
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--duration", type=float, default=0, help="Saniye; 0: Ctrl+C'ye kadar çalış")
    parser.add_argument("--interval", type=float, default=0.2)
    parser.add_argument("--fault-rate", type=float, default=0.25)
    args = parser.parse_args(argv)
    if not math.isfinite(args.duration) or args.duration < 0:
        parser.error("--duration negatif veya sonsuz olamaz")
    if not math.isfinite(args.interval) or args.interval <= 0:
        parser.error("--interval sıfırdan büyük ve sonlu olmalı")
    if not math.isfinite(args.fault_rate) or not 0 <= args.fault_rate <= 1:
        parser.error("--fault-rate 0–1 arasında olmalı")
    (ROOT / "logs").mkdir(exist_ok=True)
    children = []
    with ExitStack() as stack:
        try:
            commands = (
                ("consumer", ["-m", "consumer.payment_consumer"]),
                ("producer", ["producer/payment_producer.py", "--interval", str(args.interval),
                              "--fault-rate", str(args.fault_rate)]),
            )
            for name, command in commands:
                out = stack.enter_context((ROOT / "logs" / f"{name}.jsonl").open("w", encoding="utf-8"))
                err = stack.enter_context((ROOT / "logs" / f"{name}-errors.log").open("w", encoding="utf-8"))
                children.append(subprocess.Popen([sys.executable, *command], cwd=ROOT,
                    stdout=out, stderr=err, env=os.environ | {"PYTHONIOENCODING": "utf-8"}))
            print("Canlı akış başladı. Durdurmak için Ctrl+C. Çıktılar: logs/", flush=True)
            start = time.monotonic()
            while args.duration == 0 or time.monotonic() - start < args.duration:
                if any(child.poll() is not None for child in children):
                    print("Bir süreç durdu; logs/*-errors.log dosyalarını kontrol edin.", file=sys.stderr)
                    return 1
                time.sleep(0.25)
        except KeyboardInterrupt:
            pass
        finally:
            for child in children:
                if child.poll() is None:
                    child.terminate()
            for child in children:
                try:
                    child.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait()
    print("Producer ve consumer durduruldu.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
