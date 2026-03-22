import json
import logging
import os
import sqlite3
import threading
import time
import uuid
from datetime import datetime, timezone

import pika
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("order-service")

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "localhost")
DB_PATH = os.getenv("DB_PATH", "/tmp/orders.db")
COMMAND_EXCHANGE = "command.exchange"
EVENT_EXCHANGE = "event.exchange"

app = FastAPI(title="order-service")


class OrderCreate(BaseModel):
    product_id: str = Field(..., min_length=1)
    quantity: int = Field(..., gt=0)
    amount: float = Field(..., gt=0)


def utcnow() -> str:
    return datetime.now(timezone.utc).isoformat()


def get_conn():
    conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    return conn


def init_db():
    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS orders (
            order_id TEXT PRIMARY KEY,
            product_id TEXT NOT NULL,
            quantity INTEGER NOT NULL,
            amount REAL NOT NULL,
            status TEXT NOT NULL,
            payment_attempts INTEGER NOT NULL DEFAULT 0,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS outbox (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            exchange_name TEXT NOT NULL,
            routing_key TEXT NOT NULL,
            payload TEXT NOT NULL,
            created_at TEXT NOT NULL
        )
        """
    )
    conn.commit()
    conn.close()


def rabbit_connection():
    params = pika.ConnectionParameters(host=RABBITMQ_HOST, heartbeat=30)
    while True:
        try:
            return pika.BlockingConnection(params)
        except Exception as exc:
            logger.warning("RabbitMQ unavailable yet: %s", exc)
            time.sleep(2)


def declare_common_topology(channel):
    channel.exchange_declare(exchange=COMMAND_EXCHANGE, exchange_type="direct", durable=True)
    channel.exchange_declare(exchange=EVENT_EXCHANGE, exchange_type="topic", durable=True)


def insert_outbox(conn: sqlite3.Connection, exchange_name: str, routing_key: str, payload: dict):
    conn.execute(
        "INSERT INTO outbox(exchange_name, routing_key, payload, created_at) VALUES (?, ?, ?, ?)",
        (exchange_name, routing_key, json.dumps(payload), utcnow()),
    )


def fetch_order(order_id: str):
    conn = get_conn()
    row = conn.execute("SELECT * FROM orders WHERE order_id = ?", (order_id,)).fetchone()
    conn.close()
    return dict(row) if row else None


def create_order_and_outbox(order_id: str, order: OrderCreate, now: str):
    # Atomic outbox write: order row and initial command are stored in one DB transaction.
    conn = get_conn()
    try:
        conn.execute("BEGIN IMMEDIATE")
        conn.execute(
            "INSERT INTO orders(order_id, product_id, quantity, amount, status, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
            (order_id, order.product_id, order.quantity, order.amount, "PENDING", now, now),
        )
        insert_outbox(
            conn,
            COMMAND_EXCHANGE,
            "inventory.reserve",
            {
                "order_id": order_id,
                "product_id": order.product_id,
                "quantity": order.quantity,
                "amount": order.amount,
                "created_at": now,
            },
        )
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def outbox_publisher_loop():
    while True:
        try:
            connection = rabbit_connection()
            channel = connection.channel()
            declare_common_topology(channel)
            channel.confirm_delivery()
            while True:
                conn = get_conn()
                rows = conn.execute(
                    "SELECT id, exchange_name, routing_key, payload FROM outbox ORDER BY id LIMIT 100"
                ).fetchall()
                if not rows:
                    conn.close()
                    time.sleep(1)
                    continue
                for row in rows:
                    try:
                        channel.basic_publish(
                            exchange=row["exchange_name"],
                            routing_key=row["routing_key"],
                            body=row["payload"],
                            mandatory=False,
                            properties=pika.BasicProperties(
                                delivery_mode=2,
                                content_type="application/json",
                            ),
                        )
                    except Exception as pub_exc:
                        logger.warning(
                            "Broker nacked outbox id=%s routing_key=%s, will retry: %s",
                            row["id"], row["routing_key"], pub_exc,
                        )
                        conn.close()
                        time.sleep(2)
                        raise  # reconnect and retry
                    logger.info("Published outbox id=%s routing_key=%s", row["id"], row["routing_key"])
                    conn.execute("DELETE FROM outbox WHERE id = ?", (row["id"],))
                conn.commit()
                conn.close()
        except Exception as exc:
            logger.exception("Outbox publisher crashed: %s", exc)
            time.sleep(2)


def handle_event(routing_key: str, event: dict):
    order_id = event.get("order_id")
    if not order_id:
        logger.warning("Ignore event without order_id routing_key=%s", routing_key)
        return

    conn = get_conn()
    try:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute("SELECT * FROM orders WHERE order_id = ?", (order_id,)).fetchone()
        if not row:
            logger.warning("Order not found for event order_id=%s routing_key=%s", order_id, routing_key)
            conn.commit()
            return

        order = dict(row)
        status = order["status"]

        if routing_key == "inventory.reserved":
            if status != "PENDING":
                logger.info("Ignoring inventory.reserved for order=%s current_status=%s", order_id, status)
            else:
                conn.execute(
                    "UPDATE orders SET status = ?, updated_at = ? WHERE order_id = ?",
                    ("PAYMENT_PENDING", utcnow(), order_id),
                )
                insert_outbox(
                    conn,
                    COMMAND_EXCHANGE,
                    "payment.charge",
                    {
                        "order_id": order_id,
                        "amount": order["amount"],
                        "product_id": order["product_id"],
                        "quantity": order["quantity"],
                        "attempt": 1,
                        "requested_at": utcnow(),
                    },
                )

        elif routing_key == "inventory.rejected":
            if status != "PENDING":
                logger.info("Ignoring inventory.rejected for order=%s current_status=%s", order_id, status)
            else:
                conn.execute(
                    "UPDATE orders SET status = ?, updated_at = ? WHERE order_id = ?",
                    ("REJECTED", utcnow(), order_id),
                )

        elif routing_key == "payment.succeeded":
            if status != "PAYMENT_PENDING":
                logger.info("Ignoring payment.succeeded for order=%s current_status=%s", order_id, status)
            else:
                attempts = int(event.get("attempt", order["payment_attempts"]))
                conn.execute(
                    "UPDATE orders SET status = ?, payment_attempts = ?, updated_at = ? WHERE order_id = ?",
                    ("CONFIRMED", attempts, utcnow(), order_id),
                )
                insert_outbox(
                    conn,
                    EVENT_EXCHANGE,
                    "order.confirmed",
                    {
                        "order_id": order_id,
                        "product_id": order["product_id"],
                        "quantity": order["quantity"],
                        "amount": order["amount"],
                        "confirmed_at": utcnow(),
                    },
                )

        elif routing_key == "payment.failed":
            if status != "PAYMENT_PENDING":
                logger.info("Ignoring payment.failed for order=%s current_status=%s", order_id, status)
            else:
                attempts = int(event.get("attempt", order["payment_attempts"]))
                conn.execute(
                    "UPDATE orders SET status = ?, payment_attempts = ?, updated_at = ? WHERE order_id = ?",
                    ("CANCELLED", attempts, utcnow(), order_id),
                )
                insert_outbox(
                    conn,
                    COMMAND_EXCHANGE,
                    "inventory.release",
                    {
                        "order_id": order_id,
                        "product_id": order["product_id"],
                        "quantity": order["quantity"],
                        "released_at": utcnow(),
                    },
                )
                insert_outbox(
                    conn,
                    EVENT_EXCHANGE,
                    "order.cancelled",
                    {
                        "order_id": order_id,
                        "reason": event.get("reason", "payment_failed"),
                        "cancelled_at": utcnow(),
                    },
                )

        else:
            logger.warning("Unknown routing_key=%s order_id=%s", routing_key, order_id)

        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def event_consumer_loop():
    while True:
        try:
            connection = rabbit_connection()
            channel = connection.channel()
            declare_common_topology(channel)
            channel.queue_declare(queue="order.events.q", durable=True)
            for routing_key in [
                "inventory.reserved",
                "inventory.rejected",
                "payment.succeeded",
                "payment.failed",
            ]:
                channel.queue_bind(queue="order.events.q", exchange=EVENT_EXCHANGE, routing_key=routing_key)
            channel.basic_qos(prefetch_count=10)

            def callback(ch, method, properties, body):
                try:
                    event = json.loads(body.decode("utf-8"))
                    logger.info("Received event routing_key=%s body=%s", method.routing_key, event)
                    handle_event(method.routing_key, event)
                    ch.basic_ack(delivery_tag=method.delivery_tag)
                except Exception as exc:
                    logger.exception("Failed handling event: %s", exc)
                    ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)

            channel.basic_consume(queue="order.events.q", on_message_callback=callback)
            logger.info("Order event consumer started")
            channel.start_consuming()
        except Exception as exc:
            logger.exception("Event consumer crashed: %s", exc)
            time.sleep(2)


@app.on_event("startup")
def startup_event():
    init_db()
    threading.Thread(target=outbox_publisher_loop, daemon=True).start()
    threading.Thread(target=event_consumer_loop, daemon=True).start()


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/orders")
def list_orders():
    conn = get_conn()
    rows = conn.execute("SELECT * FROM orders ORDER BY created_at DESC").fetchall()
    conn.close()
    return [dict(row) for row in rows]


@app.get("/orders/{order_id}")
def get_order(order_id: str):
    order = fetch_order(order_id)
    if not order:
        raise HTTPException(status_code=404, detail="Order not found")
    return order


@app.post("/orders")
def create_order(order: OrderCreate):
    order_id = str(uuid.uuid4())
    now = utcnow()
    create_order_and_outbox(order_id, order, now)
    return {"order_id": order_id, "status": "PENDING", "message": "Order accepted for asynchronous processing"}
