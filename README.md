# Orders Streaming with Kafka

![CI](https://github.com/JsebastianT/orders-streaming-kafka/actions/workflows/ci.yml/badge.svg)
![Kafka](https://img.shields.io/badge/Apache_Kafka-3.9-231F20?logo=apachekafka&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-336791?logo=postgresql&logoColor=white)
![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)

A real-time pipeline for an online store with five Florida locations. A producer publishes order
events to **Apache Kafka**; a consumer validates them, sends bad events to a **dead-letter queue**,
and aggregates sales per store in **one-minute windows** that land in PostgreSQL seconds after the
orders happen.

The focus is on the parts that make streaming hard in production: delivery guarantees, replays,
late events and bad data.

## Architecture

```mermaid
flowchart LR
    P[Producer<br/>order events] -->|key = store| K[(Kafka topic<br/>orders · 3 partitions)]
    K --> C[Consumer<br/>validate · window]
    C -->|invalid + reason| D[(Kafka topic<br/>orders.dlq)]
    C -->|one transaction| DB[(PostgreSQL)]
    DB --- O[orders<br/>raw events]
    DB --- W[store_minute_sales<br/>1-minute windows]
```

## How it handles the hard parts

| Problem | How it is solved |
| --- | --- |
| **Crashes and restarts** | Offsets are committed only after the database transaction succeeds (at-least-once delivery). |
| **Duplicate delivery** | Raw orders are inserted with `ON CONFLICT DO NOTHING` and windows are upserted, so replaying events never double-counts. |
| **Ordering** | Events are keyed by store, so each store's orders stay in order within a partition. |
| **Late events** | Windows close when the watermark (latest event time minus 30 s) passes them; events that arrive later are counted and dropped. |
| **Bad data** | Malformed JSON, unknown stores, negative amounts and missing fields go to `orders.dlq` with the error in a header. |
| **Producer retries** | Idempotent producer with `acks=all`, so retries never write the same event twice. |

## Data model

**`orders`**: one row per valid order (order id, store, customer, category, items, amount, event time).

**`store_minute_sales`**: one row per store and minute:

| Column | Meaning |
| --- | --- |
| `orders`, `items` | Volume in the window |
| `revenue`, `avg_order_value` | Sales in the window |
| `unique_customers` | Distinct customers in the window |

Example query, live sales by store over the last 15 minutes:

```sql
select store_id, sum(orders) as orders, round(sum(revenue)::numeric, 2) as revenue
from store_minute_sales
where window_start > now() - interval '15 minutes'
group by store_id
order by revenue desc;
```

## Run it

```bash
git clone https://github.com/JsebastianT/orders-streaming-kafka.git
cd orders-streaming-kafka
docker compose up -d --build   # Kafka (KRaft), PostgreSQL, producer at 40 events/s, consumer
docker compose logs -f consumer
docker compose exec postgres psql -U streaming -d orders -c "select * from store_minute_sales order by window_start desc limit 10"
```

## Tests

- **Unit tests** (pytest): event validation, window assignment, watermark and late events, dead-letter
  routing, and replay idempotency, all without Kafka.
- **End-to-end test** in GitHub Actions: starts Kafka and PostgreSQL with Docker Compose, produces
  3,000 events (about 1% deliberately broken), consumes them, and checks that every valid order was
  stored and counted in a window exactly once. It then **resets the consumer offsets, replays the whole
  topic and checks the numbers again**, proving that replays are safe.

Latest end-to-end run: **3,000 events produced → 35 sent to the dead-letter queue → 2,965 orders stored
and 2,965 counted in windows ($659,306 in sales), with identical totals after the full replay.**

## Project structure

```
orders_streaming/
  producer.py   simulated store events (seeded, ~1% malformed)
  consumer.py   Kafka loop: batch, validate, aggregate, commit after write
  windows.py    tumbling windows with watermark
  sink.py       idempotent PostgreSQL writes
  models.py     order schema and validation
scripts/verify.py   end-to-end check used in CI
tests/
```

## Author

**Juan Sebastián Torres García**: Data Engineer | Software Engineer
[LinkedIn](https://www.linkedin.com/in/sebastian-torres-data)
