"""Simulate an online store: publish order events to Kafka.

About 1% of events are malformed on purpose so the consumer's dead-letter
queue has something to catch. Events are keyed by store, so each store's
orders stay in order within a partition.

Usage: python -m orders_streaming.producer --rate 50 [--count 5000]
"""

from __future__ import annotations

import argparse
import json
import logging
import random
import time
import uuid
from datetime import datetime

from confluent_kafka import Producer

from orders_streaming import config
from orders_streaming.models import CATEGORIES, STORES, Order

logger = logging.getLogger(__name__)

PRICE_RANGE = {
    "electronics": (40, 900), "home": (15, 300), "fashion": (10, 180),
    "grocery": (5, 120), "sports": (15, 250), "beauty": (8, 90),
}  # fmt: skip
STORE_WEIGHTS = (0.3, 0.28, 0.22, 0.12, 0.08)


def make_order(rng: random.Random, now: datetime | None = None) -> Order:
    category = rng.choice(CATEGORIES)
    low, high = PRICE_RANGE[category]
    items = rng.choices([1, 2, 3, 4, 5], weights=[55, 25, 11, 6, 3])[0]
    return Order(
        order_id=str(uuid.UUID(int=rng.getrandbits(128), version=4)),
        store_id=rng.choices(STORES, weights=STORE_WEIGHTS)[0],
        customer_id=f"c{rng.randint(1, 5000):05d}",
        category=category,
        items=items,
        amount=round(rng.uniform(low, high) * (1 + 0.6 * (items - 1)), 2),
        event_time=now or datetime.now(),
    )


def make_bad_event(rng: random.Random) -> bytes:
    broken = [
        b"{not valid json",
        json.dumps({"order_id": "x", "store_id": "atlantis", "customer_id": "c1",
                    "category": "home", "items": 1, "amount": 10,
                    "event_time": datetime.now().isoformat()}).encode(),
        json.dumps({"order_id": "y", "store_id": "tampa", "amount": -5}).encode(),
    ]  # fmt: skip
    return rng.choice(broken)


def events(seed: int | None = None, bad_ratio: float = 0.01):
    """Endless stream of (key, value, is_valid) tuples. The same seed gives the same stream."""
    rng = random.Random(seed)
    while True:
        if rng.random() < bad_ratio:
            yield None, make_bad_event(rng), False
        else:
            order = make_order(rng)
            yield order.store_id, order.to_json(), True


def run(rate: float, count: int | None, seed: int | None = None) -> int:
    producer = Producer({"bootstrap.servers": config.BOOTSTRAP_SERVERS, "linger.ms": 20,
                         "enable.idempotence": True, "acks": "all"})  # fmt: skip
    sent = 0
    interval = 1 / rate if rate > 0 else 0
    stream = events(seed)
    try:
        while count is None or sent < count:
            key, value, _ = next(stream)
            producer.produce(config.ORDERS_TOPIC, key=key, value=value)
            sent += 1
            producer.poll(0)
            if interval:
                time.sleep(interval)
            if sent % 1000 == 0:
                logger.info("Produced %d events", sent)
    finally:
        producer.flush(10)
    logger.info("Done: %d events", sent)
    return sent


def main() -> None:
    parser = argparse.ArgumentParser(description="Publish simulated order events")
    parser.add_argument("--rate", type=float, default=50, help="events per second (0 = max)")
    parser.add_argument("--count", type=int, default=None, help="stop after N events")
    parser.add_argument("--seed", type=int, default=None)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    run(args.rate, args.count, seed=args.seed)


if __name__ == "__main__":
    main()
