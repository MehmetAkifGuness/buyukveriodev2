import argparse
import asyncio
import json
import logging
import os
import random
import time
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from kafka import KafkaProducer
import websockets

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("candle_producer")

DEFAULT_KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
DEFAULT_KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "crypto.candles.1m")
DEFAULT_SYMBOLS = ["BTCUSDT", "ETHUSDT", "SOLUSDT"]
INTERVAL = "1m"
INTERVAL_MS = 60_000
EXCHANGE = "binance"
FLUSH_INTERVAL_SEC = 5.0

BASE_PRICES: Dict[str, float] = {
    "BTCUSDT": 95000.0,
    "ETHUSDT": 3400.0,
    "SOLUSDT": 190.0,
}

FAULT_TYPES = ("wick_inverted", "negative_close", "null_quote_volume", "bad_open_time")


def ms_to_iso_utc(ts_ms: int) -> str:
    return datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc).strftime(
        "%Y-%m-%dT%H:%M:%S.%f"
    )[:-3] + "Z"


def build_candle_payload(
    symbol: str,
    interval: str,
    open_time_ms: int,
    close_time_ms: int,
    open_p: float,
    high_p: float,
    low_p: float,
    close_p: float,
    volume: float,
    quote_volume: Optional[float],
    is_closed: bool,
) -> Dict[str, Any]:
    return {
        "event_id": str(uuid.uuid4()),
        "doc_id": f"{symbol}_{interval}_{open_time_ms}",
        "exchange": EXCHANGE,
        "symbol": symbol,
        "interval": interval,
        "open_time_ms": int(open_time_ms),
        "open_time": ms_to_iso_utc(open_time_ms),
        "close_time": ms_to_iso_utc(close_time_ms),
        "open": round(float(open_p), 6),
        "high": round(float(high_p), 6),
        "low": round(float(low_p), 6),
        "close": round(float(close_p), 6),
        "volume": round(float(volume), 6),
        "quote_volume": round(float(quote_volume), 6) if quote_volume is not None else None,
        "is_closed": bool(is_closed),
        "data_quality": "RAW",
    }


def inject_fault(candle: Dict[str, Any], fault_rate: float) -> Optional[str]:
    if fault_rate <= 0.0 or random.random() >= fault_rate:
        return None

    fault = random.choice(FAULT_TYPES)
    if fault == "wick_inverted":
        low_val = float(candle["low"])
        bad_high = round(low_val * 0.98, 6)
        if bad_high >= low_val:
            bad_high = round(low_val - 0.01, 6)
        candle["high"] = bad_high
    elif fault == "negative_close":
        close_val = float(candle["close"])
        candle["close"] = -abs(close_val) if close_val != 0.0 else -1.0
    elif fault == "null_quote_volume":
        candle["quote_volume"] = None
    elif fault == "bad_open_time":
        candle["open_time"] = "INVALID_TIMESTAMP"

    return fault


def create_producer(bootstrap_servers: str) -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        acks="all",
        enable_idempotence=True,
        retries=5,
        linger_ms=50,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )


def on_send_error(exc: BaseException) -> None:
    logger.error("Kafka send failed: %s", exc)


def publish_candle(
    producer: KafkaProducer,
    topic: str,
    candle: Dict[str, Any],
    fault_rate: float,
) -> None:
    fault = inject_fault(candle, fault_rate)
    key = candle["symbol"]
    future = producer.send(topic, key=key, value=candle)
    future.add_errback(on_send_error)

    if fault:
        logger.warning(
            "Sent FAULT[%s] %s doc_id=%s is_closed=%s",
            fault,
            key,
            candle["doc_id"],
            candle["is_closed"],
        )
    else:
        logger.info(
            "Sent %s doc_id=%s close=%s vol=%s is_closed=%s",
            key,
            candle["doc_id"],
            candle["close"],
            candle["volume"],
            candle["is_closed"],
        )


def parse_binance_kline(raw_message: str) -> Optional[Dict[str, Any]]:
    payload = json.loads(raw_message)
    data = payload.get("data", payload)
    k = data.get("k")
    if not k:
        return None

    return build_candle_payload(
        symbol=str(k["s"]).upper(),
        interval=str(k["i"]),
        open_time_ms=int(k["t"]),
        close_time_ms=int(k["T"]),
        open_p=float(k["o"]),
        high_p=float(k["h"]),
        low_p=float(k["l"]),
        close_p=float(k["c"]),
        volume=float(k["v"]),
        quote_volume=float(k["q"]),
        is_closed=bool(k["x"]),
    )


def run_mock_mode(
    producer: KafkaProducer,
    topic: str,
    symbols: List[str],
    fault_rate: float,
    mock_interval: float,
    duration: Optional[float],
) -> None:
    aligned_open_ms = (int(time.time() * 1000) // INTERVAL_MS) * INTERVAL_MS
    state: Dict[str, Dict[str, Any]] = {}
    for sym in symbols:
        start_price = BASE_PRICES.get(sym, 100.0)
        state[sym] = {
            "open_time_ms": aligned_open_ms,
            "open": start_price,
            "high": start_price,
            "low": start_price,
            "close": start_price,
            "volume": 0.0,
            "quote_volume": 0.0,
            "tick": 0,
        }

    start_ts = time.monotonic()
    last_flush = start_ts
    ticks_per_candle = 3

    logger.info(
        "Starting MOCK mode symbols=%s topic=%s fault_rate=%.2f interval=%.2fs",
        symbols,
        topic,
        fault_rate,
        mock_interval,
    )

    while True:
        if duration is not None and (time.monotonic() - start_ts) >= duration:
            logger.info("Reached requested duration (%.2fs); stopping mock mode.", duration)
            break

        for sym in symbols:
            st = state[sym]
            st["tick"] += 1
            delta_pct = random.uniform(-0.004, 0.004)
            new_close = max(0.01, st["close"] * (1.0 + delta_pct))
            wick_up = new_close * random.uniform(0.0, 0.002)
            wick_down = new_close * random.uniform(0.0, 0.002)
            st["close"] = new_close
            st["high"] = max(st["high"], new_close + wick_up)
            st["low"] = min(st["low"], max(0.01, new_close - wick_down))
            tick_vol = random.uniform(0.5, 15.0)
            st["volume"] += tick_vol
            st["quote_volume"] += tick_vol * new_close

            is_closed = st["tick"] >= ticks_per_candle
            close_time_ms = st["open_time_ms"] + INTERVAL_MS - 1

            candle = build_candle_payload(
                symbol=sym,
                interval=INTERVAL,
                open_time_ms=st["open_time_ms"],
                close_time_ms=close_time_ms,
                open_p=st["open"],
                high_p=st["high"],
                low_p=st["low"],
                close_p=st["close"],
                volume=st["volume"],
                quote_volume=st["quote_volume"],
                is_closed=is_closed,
            )
            publish_candle(producer, topic, candle, fault_rate)

            if is_closed:
                prev_close = st["close"]
                st["open_time_ms"] += INTERVAL_MS
                st["open"] = prev_close
                st["high"] = prev_close
                st["low"] = prev_close
                st["close"] = prev_close
                st["volume"] = 0.0
                st["quote_volume"] = 0.0
                st["tick"] = 0

        now = time.monotonic()
        if (now - last_flush) >= FLUSH_INTERVAL_SEC:
            producer.flush()
            last_flush = now

        if duration is not None:
            remaining = duration - (time.monotonic() - start_ts)
            if remaining <= 0:
                logger.info("Reached requested duration (%.2fs); stopping mock mode.", duration)
                break
            time.sleep(min(mock_interval, remaining))
        else:
            time.sleep(mock_interval)


async def run_websocket_mode(
    producer: KafkaProducer,
    topic: str,
    symbols: List[str],
    fault_rate: float,
    duration: Optional[float],
) -> None:
    streams = "/".join(f"{sym.lower()}@kline_{INTERVAL}" for sym in symbols)
    url = f"wss://stream.binance.com:9443/stream?streams={streams}"
    backoff = 1.0
    max_backoff = 30.0
    start_ts = time.monotonic()
    last_flush = start_ts

    logger.info(
        "Starting WebSocket mode url=%s topic=%s fault_rate=%.2f",
        url,
        topic,
        fault_rate,
    )

    while True:
        if duration is not None and (time.monotonic() - start_ts) >= duration:
            logger.info("Reached requested duration (%.2fs); stopping WebSocket mode.", duration)
            return

        try:
            async with websockets.connect(url, ping_interval=20, ping_timeout=20) as ws:
                logger.info("Connected to Binance WebSocket stream.")
                backoff = 1.0
                while True:
                    if duration is not None:
                        remaining = duration - (time.monotonic() - start_ts)
                        if remaining <= 0:
                            logger.info(
                                "Reached requested duration (%.2fs); stopping WebSocket mode.",
                                duration,
                            )
                            return
                        raw_msg = await asyncio.wait_for(ws.recv(), timeout=remaining)
                    else:
                        raw_msg = await ws.recv()

                    candle = parse_binance_kline(raw_msg)
                    if candle is not None:
                        publish_candle(producer, topic, candle, fault_rate)

                    now = time.monotonic()
                    if (now - last_flush) >= FLUSH_INTERVAL_SEC:
                        producer.flush()
                        last_flush = now
        except asyncio.TimeoutError:
            if duration is not None and (time.monotonic() - start_ts) >= duration:
                logger.info("Reached requested duration (%.2fs); stopping WebSocket mode.", duration)
                return
        except (websockets.ConnectionClosed, OSError, asyncio.CancelledError) as exc:
            if isinstance(exc, asyncio.CancelledError):
                raise
            logger.warning("WebSocket disconnected (%s); reconnecting in %.1fs...", exc, backoff)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2.0, max_backoff)
        except Exception as exc:
            logger.exception("Unexpected WebSocket error (%s); reconnecting in %.1fs...", exc, backoff)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2.0, max_backoff)


def validate_fault_rate(value: str) -> float:
    rate = float(value)
    if not (0.0 <= rate <= 1.0):
        raise argparse.ArgumentTypeError("--inject-faults must be between 0.0 and 1.0")
    return rate


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Binance / Mock 1m OHLCV Kafka producer with optional fault injection."
    )
    parser.add_argument(
        "--symbols",
        nargs="+",
        default=DEFAULT_SYMBOLS,
        help="Trading pairs to stream (default: BTCUSDT ETHUSDT SOLUSDT).",
    )
    parser.add_argument(
        "--mock",
        action="store_true",
        help="Generate simulated 1m candles instead of connecting to Binance WebSocket.",
    )
    parser.add_argument(
        "--inject-faults",
        type=validate_fault_rate,
        default=0.15,
        help="Fault injection rate between 0.0 and 1.0 (default: 0.15).",
    )
    parser.add_argument(
        "--duration",
        type=float,
        default=None,
        help="Optional run duration in seconds before clean shutdown.",
    )
    parser.add_argument(
        "--mock-interval",
        type=float,
        default=1.0,
        help="Tick interval in seconds for --mock mode (default: 1.0).",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    symbols = [s.strip().upper() for s in args.symbols if s.strip()]
    if not symbols:
        raise ValueError("At least one valid symbol must be provided via --symbols.")

    producer = create_producer(DEFAULT_KAFKA_BOOTSTRAP)
    logger.info(
        "KafkaProducer connected to %s (topic=%s, acks=all, enable_idempotence=True, retries=5, linger_ms=50)",
        DEFAULT_KAFKA_BOOTSTRAP,
        DEFAULT_KAFKA_TOPIC,
    )

    try:
        if args.mock:
            run_mock_mode(
                producer=producer,
                topic=DEFAULT_KAFKA_TOPIC,
                symbols=symbols,
                fault_rate=args.inject_faults,
                mock_interval=args.mock_interval,
                duration=args.duration,
            )
        else:
            asyncio.run(
                run_websocket_mode(
                    producer=producer,
                    topic=DEFAULT_KAFKA_TOPIC,
                    symbols=symbols,
                    fault_rate=args.inject_faults,
                    duration=args.duration,
                )
            )
    except KeyboardInterrupt:
        logger.info("Interrupted by user; shutting down cleanly.")
    finally:
        logger.info("Flushing and closing KafkaProducer...")
        producer.flush()
        producer.close()
        logger.info("KafkaProducer closed.")


if __name__ == "__main__":
    main()
