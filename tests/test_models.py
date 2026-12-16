import json
from datetime import datetime

import pytest

from orders_streaming.models import InvalidOrder, Order

GOOD = {
    "order_id": "o1", "store_id": "tampa", "customer_id": "c00001", "category": "home",
    "items": 2, "amount": 59.99, "event_time": "2026-12-15T10:00:05",
}  # fmt: skip


def test_round_trip():
    order = Order.from_json(json.dumps(GOOD))

    assert order.event_time == datetime(2026, 12, 15, 10, 0, 5)
    assert Order.from_json(order.to_json()) == order


@pytest.mark.parametrize(
    "change",
    [{"store_id": "atlantis"}, {"category": "cars"}, {"items": 0}, {"amount": -1},
     {"event_time": "yesterday"}],
)  # fmt: skip
def test_invalid_values_are_rejected(change):
    with pytest.raises(InvalidOrder):
        Order.from_json(json.dumps({**GOOD, **change}))


def test_missing_fields_and_bad_json_are_rejected():
    with pytest.raises(InvalidOrder):
        Order.from_json(json.dumps({"order_id": "x"}))
    with pytest.raises(InvalidOrder):
        Order.from_json(b"{not json")
