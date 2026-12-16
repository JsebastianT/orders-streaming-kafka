"""Tumbling one-minute windows per store, with a watermark for late events.

A window closes once the watermark (latest event time seen minus the allowed
lateness) passes its end. Events that arrive after their window closed are
counted as late and dropped from the aggregates.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta

from orders_streaming.models import Order

WINDOW = timedelta(minutes=1)


def window_start(ts: datetime) -> datetime:
    return ts.replace(second=0, microsecond=0)


@dataclass
class WindowStats:
    store_id: str
    window_start: datetime
    orders: int = 0
    items: int = 0
    revenue: float = 0.0
    customers: set[str] = field(default_factory=set)

    def add(self, order: Order) -> None:
        self.orders += 1
        self.items += order.items
        self.revenue = round(self.revenue + order.amount, 2)
        self.customers.add(order.customer_id)

    def as_row(self) -> dict:
        return {
            "store_id": self.store_id,
            "window_start": self.window_start,
            "orders": self.orders,
            "items": self.items,
            "revenue": self.revenue,
            "avg_order_value": round(self.revenue / self.orders, 2) if self.orders else 0.0,
            "unique_customers": len(self.customers),
        }


class WindowAggregator:
    def __init__(self, allowed_lateness: timedelta = timedelta(seconds=30)) -> None:
        self.allowed_lateness = allowed_lateness
        self.open: dict[tuple[str, datetime], WindowStats] = {}
        self.max_event_time: datetime | None = None
        self.late_events = 0

    @property
    def watermark(self) -> datetime | None:
        if self.max_event_time is None:
            return None
        return self.max_event_time - self.allowed_lateness

    def add(self, order: Order) -> bool:
        """Add an order to its window. Returns False if the order arrived too late."""
        start = window_start(order.event_time)
        if self.watermark is not None and start + WINDOW <= self.watermark:
            self.late_events += 1
            return False
        key = (order.store_id, start)
        if key not in self.open:
            self.open[key] = WindowStats(order.store_id, start)
        self.open[key].add(order)
        if self.max_event_time is None or order.event_time > self.max_event_time:
            self.max_event_time = order.event_time
        return True

    def pop_closed(self) -> list[WindowStats]:
        """Remove and return windows that the watermark has passed."""
        if self.watermark is None:
            return []
        closed = [k for k in self.open if k[1] + WINDOW <= self.watermark]
        return [self.open.pop(k) for k in sorted(closed, key=lambda k: (k[1], k[0]))]

    def pop_all(self) -> list[WindowStats]:
        """Flush every open window, for example on shutdown."""
        windows = [self.open[k] for k in sorted(self.open, key=lambda k: (k[1], k[0]))]
        self.open.clear()
        return windows
