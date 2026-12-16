"""End-to-end check used in CI: compare what was produced with what landed in PostgreSQL.

Usage: python -m scripts.verify --count 3000 --seed 42
"""

from __future__ import annotations

import argparse
import itertools
import sys

from sqlalchemy import func, select

from orders_streaming import sink
from orders_streaming.producer import events


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--count", type=int, required=True)
    parser.add_argument("--seed", type=int, required=True)
    args = parser.parse_args()

    produced = list(itertools.islice(events(args.seed), args.count))
    expected_valid = sum(1 for _, _, ok in produced if ok)

    engine = sink.get_engine()
    with engine.connect() as conn:
        stored = conn.execute(select(func.count()).select_from(sink.orders)).scalar_one()
        in_windows = conn.execute(select(func.sum(sink.store_minute_sales.c.orders))).scalar_one()
        revenue_orders = conn.execute(
            select(func.round(func.sum(sink.orders.c.amount)))
        ).scalar_one()
        revenue_windows = conn.execute(
            select(func.round(func.sum(sink.store_minute_sales.c.revenue)))
        ).scalar_one()

    print(f"produced={args.count} expected_valid={expected_valid} stored={stored} "
          f"in_windows={in_windows} revenue={revenue_orders}/{revenue_windows}")  # fmt: skip
    ok = stored == expected_valid == in_windows and revenue_orders == revenue_windows
    status = "passed" if ok else "FAILED"
    print(f"::notice title=End-to-end check {status}::{args.count} produced, "
          f"{args.count - expected_valid} sent to the DLQ, {stored} stored, "
          f"{in_windows} counted in windows, revenue ${revenue_orders:,.0f}")  # fmt: skip
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
