"""Consume order events, aggregate them per store and minute, and write to PostgreSQL.

Delivery guarantee: offsets are committed only after the database transaction
succeeds (at-least-once), and every write is idempotent, so a crash and replay
never double-counts orders. Invalid events go to a dead-letter topic with the
reason attached as a header.

Usage: python -m orders_streaming.consumer [--max-idle-seconds 15]
"""

from __future__ import annotations

import argparse
import logging
import signal
import time

from confluent_kafka import Consumer, KafkaError, Message, Producer

from orders_streaming import config, sink
from orders_streaming.models import InvalidOrder, Order
from orders_streaming.windows import WindowAggregator

logger = logging.getLogger(__name__)


class OrderProcessor:
    """Kafka-independent core: validate, aggregate and persist a batch of messages."""

    def __init__(self, engine, dead_letter) -> None:
        self.engine = engine
        self.dead_letter = dead_letter
        self.aggregator = WindowAggregator()
        self.stats = {"valid": 0, "invalid": 0, "late": 0, "windows_written": 0}

    def process(self, payloads: list[bytes]) -> None:
        valid: list[Order] = []
        for payload in payloads:
            try:
                order = Order.from_json(payload)
            except InvalidOrder as exc:
                self.stats["invalid"] += 1
                self.dead_letter(payload, str(exc))
                continue
            valid.append(order)
            if not self.aggregator.add(order):
                self.stats["late"] += 1

        with self.engine.begin() as conn:
            self.stats["valid"] += sink.insert_orders(conn, valid)
            self.stats["windows_written"] += sink.upsert_windows(conn, self.aggregator.pop_closed())

    def flush(self) -> None:
        with self.engine.begin() as conn:
            self.stats["windows_written"] += sink.upsert_windows(conn, self.aggregator.pop_all())


def run(max_idle_seconds: float | None = None) -> dict:
    engine = sink.get_engine()
    sink.init_db(engine)
    dlq = Producer({"bootstrap.servers": config.BOOTSTRAP_SERVERS})
    consumer = Consumer({
        "bootstrap.servers": config.BOOTSTRAP_SERVERS,
        "group.id": config.CONSUMER_GROUP,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })  # fmt: skip
    consumer.subscribe([config.ORDERS_TOPIC])

    def send_to_dlq(payload: bytes, reason: str) -> None:
        dlq.produce(config.DLQ_TOPIC, value=payload, headers={"error": reason})

    processor = OrderProcessor(engine, send_to_dlq)
    stopping = False

    def stop(*_):
        nonlocal stopping
        stopping = True

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    last_message = time.monotonic()
    try:
        while not stopping:
            messages: list[Message] = consumer.consume(config.BATCH_SIZE, timeout=1.0)
            payloads = []
            for msg in messages:
                if msg.error():
                    if msg.error().code() != KafkaError._PARTITION_EOF:
                        logger.error("Kafka error: %s", msg.error())
                    continue
                payloads.append(msg.value())
            if payloads:
                processor.process(payloads)
                dlq.flush(5)
                consumer.commit(asynchronous=False)
                last_message = time.monotonic()
                logger.info("Processed %d events · totals %s", len(payloads), processor.stats)
            elif (
                max_idle_seconds is not None and time.monotonic() - last_message > max_idle_seconds
            ):
                logger.info("No events for %ss, stopping", max_idle_seconds)
                break
    finally:
        processor.flush()
        dlq.flush(5)
        consumer.close()
    logger.info("Final totals: %s", processor.stats)
    return processor.stats


def main() -> None:
    parser = argparse.ArgumentParser(description="Aggregate order events into PostgreSQL")
    parser.add_argument(
        "--max-idle-seconds",
        type=float,
        default=None,
        help="exit after this many seconds without events (default: run forever)",
    )
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    run(args.max_idle_seconds)


if __name__ == "__main__":
    main()
