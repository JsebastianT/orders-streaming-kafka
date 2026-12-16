import json
from datetime import datetime, timedelta

import pytest
from sqlalchemy import func, select

from orders_streaming import sink
from orders_streaming.consumer import OrderProcessor
from orders_streaming.models import Order


@pytest.fixture
def engine():
    engine = sink.get_engine("sqlite:///:memory:")
    sink.init_db(engine)
    return engine


def payload(i: int, seconds: int, store="tampa", amount=20.0) -> bytes:
    ts = datetime(2026, 12, 15, 10, 0, 0) + timedelta(seconds=seconds)
    return Order(f"o{i}", store, f"c{i}", "home", 1, amount, ts).to_json()


def count(engine, table) -> int:
    with engine.connect() as conn:
        return conn.execute(select(func.count()).select_from(table)).scalar_one()


def test_valid_events_are_stored_and_invalid_go_to_dlq(engine):
    dlq = []
    processor = OrderProcessor(engine, lambda p, reason: dlq.append(reason))

    processor.process([payload(1, 5), b"{broken", payload(2, 10)])

    assert count(engine, sink.orders) == 2
    assert processor.stats["invalid"] == 1
    assert "malformed" in dlq[0]


def test_closed_windows_are_written(engine):
    processor = OrderProcessor(engine, lambda *_: None)
    processor.process([payload(1, 5), payload(2, 20, amount=30.0), payload(3, 120)])

    with engine.connect() as conn:
        row = conn.execute(select(sink.store_minute_sales)).mappings().one()
    assert row["orders"] == 2
    assert row["revenue"] == 50.0
    assert row["avg_order_value"] == 25.0


def test_replayed_events_are_not_double_counted(engine):
    batch = [payload(1, 5), payload(2, 20)]
    OrderProcessor(engine, lambda *_: None).process(batch)
    second = OrderProcessor(engine, lambda *_: None)
    second.process(batch)
    second.flush()

    assert count(engine, sink.orders) == 2
    with engine.connect() as conn:
        assert conn.execute(select(sink.store_minute_sales.c.orders)).scalar_one() == 2


def test_flush_writes_open_windows(engine):
    processor = OrderProcessor(engine, lambda *_: None)
    processor.process([payload(1, 5, store="miami")])
    assert count(engine, sink.store_minute_sales) == 0

    processor.flush()

    assert count(engine, sink.store_minute_sales) == 1
    assert json.loads(Order.from_json(payload(1, 5)).to_json())["store_id"] == "tampa"
