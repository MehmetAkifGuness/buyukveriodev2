import argparse
import json
import logging
import math
import os
import time
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

from elasticsearch import Elasticsearch, helpers
from kafka import KafkaConsumer

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("candle_consumer")

DEFAULT_KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
DEFAULT_KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "crypto.candles.1m")
DEFAULT_KAFKA_GROUP_ID = os.getenv("KAFKA_GROUP_ID", "es-candle-indexer-v1")
DEFAULT_ES_URL = os.getenv("ES_URL", "http://localhost:9200")
DEFAULT_ES_INDEX = os.getenv("ES_INDEX", "crypto-candles-1m")


def _now_iso_utc() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def _is_valid_iso8601(value: Any) -> bool:
    if not isinstance(value, str) or not value.strip():
        return False
    candidate = value.strip()
    if candidate.endswith("Z"):
        candidate = candidate[:-1] + "+00:00"
    try:
        datetime.fromisoformat(candidate)
        return True
    except ValueError:
        return False


def _iso_to_ms(iso_str: str) -> int:
    candidate = iso_str.strip()
    if candidate.endswith("Z"):
        candidate = candidate[:-1] + "+00:00"
    dt = datetime.fromisoformat(candidate)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.timestamp() * 1000)


def _to_finite_float(value: Any) -> Optional[float]:
    if value is None or isinstance(value, bool):
        return None
    try:
        num = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(num):
        return None
    return num


def _to_non_neg_int(value: Any) -> Optional[int]:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value if value >= 0 else None
    if isinstance(value, float):
        if math.isfinite(value) and value >= 0:
            return int(value)
        return None
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(parsed) or parsed < 0:
        return None
    return int(parsed)


def repair_candle(
    doc: Dict[str, Any],
    last_valid_close: Optional[Dict[str, float]] = None,
) -> Dict[str, Any]:
    """Validate and repair a raw 1m candle document into the strict 17-field ES schema."""
    if last_valid_close is None:
        last_valid_close = {}

    repairs: List[str] = []

    raw_symbol = doc.get("symbol")
    if isinstance(raw_symbol, str) and raw_symbol.strip():
        symbol = raw_symbol.strip().upper()
    else:
        symbol = "UNKNOWN"
        repairs.append("missing_symbol")

    raw_exchange = doc.get("exchange")
    if isinstance(raw_exchange, str) and raw_exchange.strip():
        exchange = raw_exchange.strip().lower()
    else:
        exchange = "binance"
        repairs.append("missing_exchange")

    raw_interval = doc.get("interval")
    if isinstance(raw_interval, str) and raw_interval.strip():
        interval = raw_interval.strip()
    else:
        interval = "1m"
        repairs.append("missing_interval")

    raw_open_time = doc.get("open_time")
    if _is_valid_iso8601(raw_open_time):
        open_time = str(raw_open_time).strip()
    else:
        open_time = _now_iso_utc()
        repairs.append("invalid_open_time")

    raw_close_time = doc.get("close_time")
    if _is_valid_iso8601(raw_close_time):
        close_time = str(raw_close_time).strip()
    else:
        close_time = _now_iso_utc()
        repairs.append("invalid_close_time")

    open_time_ms = _to_non_neg_int(doc.get("open_time_ms"))
    if open_time_ms is None:
        open_time_ms = _iso_to_ms(open_time)
        repairs.append("invalid_open_time_ms")

    fallback_price = last_valid_close.get(symbol, 1.0)
    raw_close_num = _to_finite_float(doc.get("close"))

    prices: Dict[str, float] = {}
    for field in ("open", "high", "low", "close"):
        val = _to_finite_float(doc.get(field))
        if val is None or val <= 0.0:
            prices[field] = fallback_price
            repairs.append(f"invalid_{field}")
        else:
            prices[field] = val

    if raw_close_num is not None and raw_close_num > 0.0:
        last_valid_close[symbol] = raw_close_num

    max_body = max(prices["open"], prices["close"])
    min_body = min(prices["open"], prices["close"])

    if prices["high"] < max_body:
        prices["high"] = max_body
        repairs.append("clamped_high_to_body")

    if prices["low"] > min_body:
        prices["low"] = min_body
        repairs.append("clamped_low_to_body")

    volume = _to_finite_float(doc.get("volume"))
    if volume is None or volume < 0.0:
        volume = 0.0
        repairs.append("invalid_volume")

    quote_volume = _to_finite_float(doc.get("quote_volume"))
    if quote_volume is None or quote_volume < 0.0:
        quote_volume = round(prices["close"] * volume, 4)
        repairs.append("recomputed_quote_volume")

    raw_is_closed = doc.get("is_closed")
    if isinstance(raw_is_closed, bool):
        is_closed = raw_is_closed
    elif raw_is_closed is None:
        is_closed = False
        repairs.append("invalid_is_closed")
    else:
        is_closed = bool(raw_is_closed)

    raw_event_id = doc.get("event_id")
    if isinstance(raw_event_id, str) and raw_event_id.strip():
        event_id = raw_event_id.strip()
    else:
        event_id = str(uuid.uuid4())
        repairs.append("missing_event_id")

    raw_doc_id = doc.get("doc_id")
    if isinstance(raw_doc_id, str) and raw_doc_id.strip():
        doc_id = raw_doc_id.strip()
    else:
        doc_id = f"{symbol}_{interval}_{open_time_ms}"
        repairs.append("missing_doc_id")

    data_quality = "REPAIRED" if repairs else "CLEAN"

    return {
        "event_id": event_id,
        "doc_id": doc_id,
        "exchange": exchange,
        "symbol": symbol,
        "interval": interval,
        "open_time_ms": open_time_ms,
        "open_time": open_time,
        "close_time": close_time,
        "open": prices["open"],
        "high": prices["high"],
        "low": prices["low"],
        "close": prices["close"],
        "volume": volume,
        "quote_volume": quote_volume,
        "is_closed": is_closed,
        "data_quality": data_quality,
        "repairs": repairs,
    }


def bulk_index_candles(
    es: Elasticsearch,
    index: str,
    docs: List[Dict[str, Any]],
    refresh: bool,
) -> Tuple[int, int, bool]:
    """Index repaired candles into ES using idempotent upsert (_id = doc_id)."""
    actions = [
        {
            "_op_type": "index",
            "_index": index,
            "_id": d["doc_id"],
            "_source": d,
        }
        for d in docs
    ]

    try:
        success_count, errors = helpers.bulk(
            es,
            actions,
            refresh=refresh,
            raise_on_error=False,
            raise_on_exception=False,
        )
    except Exception:
        logger.exception("Bulk indexing transport failure for batch of %d docs", len(docs))
        return 0, len(docs), False

    error_count = 0
    if isinstance(errors, list):
        error_count = len(errors)
        for err in errors:
            logger.error("ES bulk item error: %s", err)
    elif errors:
        error_count = int(errors)
        logger.error("ES bulk returned %d error(s)", error_count)

    return int(success_count), error_count, True


def positive_int(value: str) -> int:
    ival = int(value)
    if ival < 1:
        raise argparse.ArgumentTypeError("Value must be >= 1")
    return ival


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Kafka 1m candle consumer with validation, repair, and Elasticsearch bulk upsert."
    )
    parser.add_argument(
        "--batch-size",
        type=positive_int,
        default=25,
        help="Number of messages per Elasticsearch bulk batch (default: 25).",
    )
    parser.add_argument(
        "--max-batches",
        type=positive_int,
        default=None,
        help="Optional maximum number of non-empty batches to process before exiting.",
    )
    parser.add_argument(
        "--refresh",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Refresh Elasticsearch index after each bulk batch (default: True).",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()

    consumer = KafkaConsumer(
        DEFAULT_KAFKA_TOPIC,
        bootstrap_servers=DEFAULT_KAFKA_BOOTSTRAP,
        group_id=DEFAULT_KAFKA_GROUP_ID,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
    )
    es = Elasticsearch(DEFAULT_ES_URL)

    logger.info(
        "Started consumer topic=%s bootstrap=%s group_id=%s es_url=%s es_index=%s "
        "batch_size=%d max_batches=%s refresh=%s",
        DEFAULT_KAFKA_TOPIC,
        DEFAULT_KAFKA_BOOTSTRAP,
        DEFAULT_KAFKA_GROUP_ID,
        DEFAULT_ES_URL,
        DEFAULT_ES_INDEX,
        args.batch_size,
        args.max_batches,
        args.refresh,
    )

    last_valid_close: Dict[str, float] = {}
    batch: List[Dict[str, Any]] = []
    batch_start_ts: Optional[float] = None
    batches_processed = 0

    total_messages = 0
    clean_messages = 0
    repaired_messages = 0
    parse_errors = 0
    es_indexed = 0
    es_errors = 0

    batch_max_wait_sec = 2.0

    def flush_batch() -> None:
        nonlocal batch, batch_start_ts, batches_processed, es_indexed, es_errors
        if not batch:
            return

        batch_clean = sum(1 for d in batch if d["data_quality"] == "CLEAN")
        batch_repaired = len(batch) - batch_clean
        ok_count, err_count, committed_safe = bulk_index_candles(
            es=es,
            index=DEFAULT_ES_INDEX,
            docs=batch,
            refresh=args.refresh,
        )
        es_indexed += ok_count
        es_errors += err_count

        if committed_safe:
            consumer.commit()
            batches_processed += 1
            logger.info(
                "Committed batch #%d size=%d (CLEAN=%d REPAIRED=%d es_ok=%d es_err=%d)",
                batches_processed,
                len(batch),
                batch_clean,
                batch_repaired,
                ok_count,
                err_count,
            )
            batch = []
            batch_start_ts = None
        else:
            logger.warning(
                "Skipping offset commit for batch size=%d due to bulk failure.",
                len(batch),
            )

    try:
        while True:
            if args.max_batches is not None and batches_processed >= args.max_batches:
                logger.info("Reached --max-batches=%d; exiting.", args.max_batches)
                break

            records = consumer.poll(timeout_ms=1500, max_records=args.batch_size - len(batch))
            got_records = False

            for tp_records in records.values():
                for msg in tp_records:
                    got_records = True
                    total_messages += 1
                    try:
                        raw_str = msg.value.decode("utf-8") if isinstance(msg.value, (bytes, bytearray)) else str(msg.value)
                        payload = json.loads(raw_str)
                        if not isinstance(payload, dict):
                            raise ValueError(f"Expected JSON object, got {type(payload).__name__}")
                    except Exception as exc:
                        parse_errors += 1
                        logger.error(
                            "Skipping malformed message at %s[%d]@%d: %s",
                            msg.topic,
                            msg.partition,
                            msg.offset,
                            exc,
                        )
                        continue

                    cleaned = repair_candle(payload, last_valid_close)
                    if cleaned["data_quality"] == "CLEAN":
                        clean_messages += 1
                    else:
                        repaired_messages += 1
                        logger.info(
                            "Repaired %s doc_id=%s repairs=%s",
                            cleaned["symbol"],
                            cleaned["doc_id"],
                            cleaned["repairs"],
                        )

                    if batch_start_ts is None:
                        batch_start_ts = time.monotonic()
                    batch.append(cleaned)

                    if len(batch) >= args.batch_size:
                        flush_batch()
                        if args.max_batches is not None and batches_processed >= args.max_batches:
                            break
                if args.max_batches is not None and batches_processed >= args.max_batches:
                    break

            if args.max_batches is not None and batches_processed >= args.max_batches:
                logger.info("Reached --max-batches=%d; exiting.", args.max_batches)
                break

            if batch:
                elapsed = time.monotonic() - (batch_start_ts or time.monotonic())
                if not got_records or elapsed >= batch_max_wait_sec:
                    flush_batch()
    except KeyboardInterrupt:
        logger.info("Interrupted by user; flushing remaining batch...")
        if batch:
            flush_batch()
    finally:
        logger.info(
            "Consumer summary: batches=%d total=%d clean=%d repaired=%d parse_errors=%d "
            "es_indexed=%d es_errors=%d",
            batches_processed,
            total_messages,
            clean_messages,
            repaired_messages,
            parse_errors,
            es_indexed,
            es_errors,
        )
        consumer.close()
        es.close()
        logger.info("Consumer and Elasticsearch client closed.")


if __name__ == "__main__":
    main()
