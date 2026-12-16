from datetime import datetime, timedelta

from orders_streaming.models import Order
from orders_streaming.windows import WindowAggregator, window_start


def order(second_offset: int, store="tampa", amount=10.0, customer="c1", oid=None) -> Order:
    ts = datetime(2026, 12, 15, 10, 0, 0) + timedelta(seconds=second_offset)
    return Order(
        oid or f"o{second_offset}{store}{customer}", store, customer, "home", 1, amount, ts
    )


def test_window_start_truncates_to_minute():
    assert window_start(datetime(2026, 1, 1, 10, 5, 59, 999)) == datetime(2026, 1, 1, 10, 5)


def test_orders_are_grouped_by_store_and_minute():
    agg = WindowAggregator()
    for o in [order(5), order(20, customer="c2"), order(30, store="miami"), order(65)]:
        agg.add(o)

    stats = {(w.store_id, w.window_start.minute): w for w in agg.pop_all()}

    assert stats[("tampa", 0)].orders == 2
    assert stats[("tampa", 0)].as_row()["unique_customers"] == 2
    assert stats[("tampa", 0)].as_row()["avg_order_value"] == 10.0
    assert stats[("miami", 0)].orders == 1
    assert stats[("tampa", 1)].orders == 1


def test_windows_close_after_the_watermark_passes():
    agg = WindowAggregator(allowed_lateness=timedelta(seconds=30))
    agg.add(order(10))
    agg.add(order(80))  # watermark = 10:00:50, minute 0 still open
    assert agg.pop_closed() == []

    agg.add(order(95))  # watermark = 10:01:05, minute 0 closes
    closed = agg.pop_closed()

    assert [w.window_start.minute for w in closed] == [0]
    assert len(agg.open) == 1


def test_late_events_are_dropped_and_counted():
    agg = WindowAggregator(allowed_lateness=timedelta(seconds=30))
    agg.add(order(10))
    agg.add(order(200))  # watermark 10:02:50

    assert agg.add(order(15, customer="late")) is False
    assert agg.late_events == 1
