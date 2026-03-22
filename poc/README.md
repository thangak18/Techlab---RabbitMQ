# RabbitMQ PoC for the Techlab Exercise

This proof-of-concept demonstrates why RabbitMQ is a good fit for the exercise scenario.

## What it shows

- `order-service` accepts order requests quickly and returns `PENDING` immediately.
- `inventory-service` reserves stock asynchronously.
- `payment-service` simulates intermittent failures and retries through RabbitMQ.
- `notification-service` consumes events without blocking the order flow.
- `analytics-service` consumes all business events on its own queue, so slow analytics does not affect critical user traffic.

## Reliability improvements included

- Atomic outbox for order creation: the order row and first command message intent are written in one DB transaction.
- Event-state guard in order workflow: duplicate or late events are ignored when state is no longer valid.
- Persistent payment idempotency: terminal payment result is stored in SQLite to survive service restarts.

## Topology

Exchanges:
- `command.exchange` (direct)
- `event.exchange` (topic)

Important routing keys:
- Commands: `inventory.reserve`, `inventory.release`, `payment.charge`, `payment.retry`
- Events: `inventory.reserved`, `inventory.rejected`, `payment.succeeded`, `payment.failed`, `order.confirmed`, `order.cancelled`

## Run

### Option A — Docker Compose (cách khuyến nghị)

> Yêu cầu: Docker Desktop đang chạy (Docker daemon available).

```bash
cd poc
docker compose up --build
```

### Option B — Chạy local, không cần Docker

> Dùng khi Docker daemon chưa khởi động hoặc không có Docker.  
> Yêu cầu: **Python 3.10+** và **Homebrew** (macOS) / **apt** (Ubuntu/Debian).

**Cách 1 — Script tự động (khuyến nghị)**

```bash
bash poc/scripts/run_local.sh
```

Script sẽ tự:
1. Cài và khởi động RabbitMQ qua Homebrew / apt nếu chưa có.
2. Tạo một Python virtual environment dùng chung (`poc/.venv`).
3. Cài toàn bộ dependencies của 5 services.
4. Khởi động từng service ở background, in log ra `/tmp/<service>.log`.

**Cách 2 — Thủ công từng bước**

```bash
# 1. Cài & chạy RabbitMQ (macOS)
brew install rabbitmq
brew services start rabbitmq

# 2. Tạo venv và cài deps
cd poc
python3 -m venv .venv && source .venv/bin/activate
for svc in order-service inventory-service payment-service notification-service analytics-service; do
    pip install -q -r $svc/requirements.txt
done

# 3. Khởi động từng service trong từng terminal riêng
# Terminal 1 - order-service
RABBITMQ_HOST=localhost DB_PATH=/tmp/orders.db \
    uvicorn --app-dir order-service app:app --host 0.0.0.0 --port 8000

# Terminal 2 - inventory-service
RABBITMQ_HOST=localhost python3 inventory-service/app.py

# Terminal 3 - payment-service
RABBITMQ_HOST=localhost PAYMENT_FAILURE_RATE=0.35 \
    PAYMENT_MAX_RETRIES=3 PAYMENT_RETRY_DELAY_MS=5000 \
    PAYMENT_DB_PATH=/tmp/payments.db python3 payment-service/app.py

# Terminal 4 - notification-service
RABBITMQ_HOST=localhost python3 notification-service/app.py

# Terminal 5 - analytics-service
RABBITMQ_HOST=localhost ANALYTICS_DELAY_SECONDS=2.0 \
    python3 analytics-service/app.py
```

Order API (cả hai option):
- `POST http://localhost:8000/orders`
- `GET  http://localhost:8000/orders/<order_id>`
- `GET  http://localhost:8000/orders`
- `GET  http://localhost:8000/health`

RabbitMQ management UI:
- http://localhost:15672
- user: `guest`
- password: `guest`

## Example request

```bash
curl -X POST http://localhost:8000/orders \
  -H 'Content-Type: application/json' \
  -d '{"product_id":"sku-1","quantity":2,"amount":199.0}'
```

## Load simulation

```bash
python scripts/load_test.py --requests 50 --concurrency 10
```

## Reproducible experiment output (for report evidence)

```bash
python scripts/experiment_report.py --requests 100 --concurrency 20 --settle-seconds 20
```

This prints:
- request latency stats (`avg`, `p50`, `p95`, `max`)
- accepted order count
- final order status distribution (e.g. `CONFIRMED`, `CANCELLED`, `REJECTED`)
- a ready-to-paste Markdown summary table for your report

## Notes

- This PoC focuses on message-driven flow, retries, and decoupling.
- Inventory concurrency is shown with an in-process lock for the demo. In production, it should use database transactions or optimistic locking.
- SQLite is used for lightweight local demo storage.
