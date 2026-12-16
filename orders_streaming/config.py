"""Settings, read from environment variables."""

import os

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
ORDERS_TOPIC = os.getenv("ORDERS_TOPIC", "orders")
DLQ_TOPIC = os.getenv("DLQ_TOPIC", "orders.dlq")
CONSUMER_GROUP = os.getenv("CONSUMER_GROUP", "orders-aggregator")
BATCH_SIZE = int(os.getenv("CONSUMER_BATCH_SIZE", "500"))
