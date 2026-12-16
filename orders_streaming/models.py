"""Order events and their validation."""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from datetime import datetime

STORES = ("tampa", "miami", "orlando", "jacksonville", "tallahassee")
CATEGORIES = ("electronics", "home", "fashion", "grocery", "sports", "beauty")


class InvalidOrder(ValueError):
    """Raised when an event cannot be parsed into a valid order."""


@dataclass(frozen=True)
class Order:
    order_id: str
    store_id: str
    customer_id: str
    category: str
    items: int
    amount: float
    event_time: datetime

    def to_json(self) -> bytes:
        payload = asdict(self)
        payload["event_time"] = self.event_time.isoformat()
        return json.dumps(payload).encode()

    @classmethod
    def from_json(cls, raw: bytes | str) -> Order:
        try:
            data = json.loads(raw)
            order = cls(
                order_id=str(data["order_id"]),
                store_id=str(data["store_id"]),
                customer_id=str(data["customer_id"]),
                category=str(data["category"]),
                items=int(data["items"]),
                amount=round(float(data["amount"]), 2),
                event_time=datetime.fromisoformat(data["event_time"]),
            )
        except (json.JSONDecodeError, KeyError, TypeError, ValueError) as exc:
            raise InvalidOrder(f"malformed event: {exc}") from exc
        order.validate()
        return order

    def validate(self) -> None:
        if self.store_id not in STORES:
            raise InvalidOrder(f"unknown store '{self.store_id}'")
        if self.category not in CATEGORIES:
            raise InvalidOrder(f"unknown category '{self.category}'")
        if self.items <= 0:
            raise InvalidOrder("items must be positive")
        if self.amount <= 0:
            raise InvalidOrder("amount must be positive")
