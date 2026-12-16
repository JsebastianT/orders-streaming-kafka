"""PostgreSQL sink. Writes are idempotent, so replaying events after a crash is safe."""

from __future__ import annotations

import os
from collections.abc import Iterable
from datetime import UTC, datetime

from sqlalchemy import (
    Column,
    DateTime,
    Float,
    Integer,
    MetaData,
    String,
    Table,
    create_engine,
)
from sqlalchemy.dialects import postgresql, sqlite
from sqlalchemy.engine import Connection, Engine

from orders_streaming.models import Order
from orders_streaming.windows import WindowStats

DEFAULT_URL = "postgresql+psycopg2://streaming:streaming@localhost:5432/orders"

metadata = MetaData()

orders = Table(
    "orders",
    metadata,
    Column("order_id", String(36), primary_key=True),
    Column("store_id", String(32), nullable=False),
    Column("customer_id", String(32), nullable=False),
    Column("category", String(32), nullable=False),
    Column("items", Integer, nullable=False),
    Column("amount", Float, nullable=False),
    Column("event_time", DateTime, nullable=False),
    Column("ingested_at", DateTime(timezone=True), nullable=False),
)

store_minute_sales = Table(
    "store_minute_sales",
    metadata,
    Column("store_id", String(32), primary_key=True),
    Column("window_start", DateTime, primary_key=True),
    Column("orders", Integer, nullable=False),
    Column("items", Integer, nullable=False),
    Column("revenue", Float, nullable=False),
    Column("avg_order_value", Float, nullable=False),
    Column("unique_customers", Integer, nullable=False),
)


def get_engine(url: str | None = None) -> Engine:
    return create_engine(url or os.getenv("DATABASE_URL", DEFAULT_URL), future=True)


def init_db(engine: Engine) -> None:
    metadata.create_all(engine)


def _dialect(conn: Connection):
    return {"postgresql": postgresql, "sqlite": sqlite}[conn.dialect.name]


def insert_orders(conn: Connection, batch: Iterable[Order]) -> int:
    """Insert raw orders, skipping ones already stored (Kafka may redeliver after a restart).

    Returns the number of orders received, including any that were already stored.
    """
    now = datetime.now(UTC)
    rows = [
        {**{c.name: getattr(o, c.name) for c in orders.columns if c.name != "ingested_at"},
         "ingested_at": now}
        for o in batch
    ]  # fmt: skip
    if not rows:
        return 0
    stmt = _dialect(conn).insert(orders).on_conflict_do_nothing(index_elements=["order_id"])
    conn.execute(stmt, rows)
    return len(rows)


def upsert_windows(conn: Connection, windows: Iterable[WindowStats]) -> int:
    """Write closed windows. Re-running a window replaces its numbers."""
    rows = [w.as_row() for w in windows]
    if not rows:
        return 0
    stmt = _dialect(conn).insert(store_minute_sales)
    stmt = stmt.on_conflict_do_update(
        index_elements=["store_id", "window_start"],
        set_={c: stmt.excluded[c] for c in rows[0] if c not in ("store_id", "window_start")},
    )
    conn.execute(stmt, rows)
    return len(rows)
