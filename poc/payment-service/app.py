import json
import logging
import os
import random
import sqlite3
import time

import pika

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("payment-service")

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "localhost")
COMMAND_EXCHANGE = "command.exchange"
EVENT_EXCHANGE = "event.exchange"
FAILURE_RATE = float(os.getenv("PAYMENT_FAILURE_RATE", "0.3"))
MAX_RETRIES = int(os.getenv("PAYMENT_MAX_RETRIES", "3"))
RETRY_DELAY_MS = int(os.getenv("PAYMENT_RETRY_DELAY_MS", "5000"))
PAYMENT_DB_PATH = os.getenv("PAYMENT_DB_PATH", "/tmp/payment.db")


def rabbit_connection():
    params = pika.ConnectionParameters(host=RABBITMQ_HOST, heartbeat=30)
    while True:
        try:
            return pika.BlockingConnection(params)
        except Exception as exc:
            logger.warning("RabbitMQ unavailable yet: %s", exc)
            time.sleep(2)


def get_conn():
    conn = sqlite3.connect(PAYMENT_DB_PATH, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    return conn


def init_db():
    db_dir = os.path.dirname(PAYMENT_DB_PATH)
    if db_dir:
        os.makedirs(db_dir, exist_ok=True)

    conn = get_conn()
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS payment_results (
            order_id TEXT PRIMARY KEY,
            status TEXT NOT NULL,
            attempt INTEGER NOT NULL,
            updated_at REAL NOT NULL
        )
        """
    )
    conn.commit()
    conn.close()


def get_terminal_result(order_id: str):
    conn = get_conn()
    row = conn.execute(
        "SELECT order_id, status, attempt, updated_at FROM payment_results WHERE order_id = ?",
        (order_id,),
    ).fetchone()
    conn.close()
    return dict(row) if row else None


def save_terminal_result(order_id: str, status: str, attempt: int):
    conn = get_conn()
    conn.execute(
        """
        INSERT INTO payment_results(order_id, status, attempt, updated_at)
        VALUES (?, ?, ?, ?)
        ON CONFLICT(order_id) DO UPDATE SET
            status = excluded.status,
            attempt = excluded.attempt,
            updated_at = excluded.updated_at
        """,
        (order_id, status, attempt, time.time()),
    )
    conn.commit()
    conn.close()


def declare_topology(channel):
    channel.exchange_declare(exchange=COMMAND_EXCHANGE, exchange_type="direct", durable=True)
    channel.exchange_declare(exchange=EVENT_EXCHANGE, exchange_type="topic", durable=True)
    channel.queue_declare(queue="payment.charge.q", durable=True)
    channel.queue_bind(queue="payment.charge.q", exchange=COMMAND_EXCHANGE, routing_key="payment.charge")
    channel.queue_declare(
        queue="payment.retry.q",
        durable=True,
        arguments={
            "x-message-ttl": RETRY_DELAY_MS,
            "x-dead-letter-exchange": COMMAND_EXCHANGE,
            "x-dead-letter-routing-key": "payment.charge",
        },
    )
    channel.queue_bind(queue="payment.retry.q", exchange=COMMAND_EXCHANGE, routing_key="payment.retry")


def publish(channel, exchange: str, routing_key: str, payload: dict):
    channel.basic_publish(
        exchange=exchange,
        routing_key=routing_key,
        body=json.dumps(payload),
        properties=pika.BasicProperties(delivery_mode=2, content_type="application/json"),
    )


def process_payment(channel, payload: dict):
    order_id = payload["order_id"]
    attempt = int(payload.get("attempt", 1))

    terminal = get_terminal_result(order_id)
    if terminal:
        logger.info(
            "Payment already terminal for order=%s status=%s attempt=%s",
            order_id,
            terminal["status"],
            terminal["attempt"],
        )
        return

    should_fail = random.random() < FAILURE_RATE
    if should_fail:
        if attempt < MAX_RETRIES:
            logger.info("Payment temporary failure order=%s attempt=%s", order_id, attempt)
            retry_payload = dict(payload)
            retry_payload["attempt"] = attempt + 1
            publish(channel, COMMAND_EXCHANGE, "payment.retry", retry_payload)
        else:
            logger.info("Payment permanently failed order=%s attempts=%s", order_id, attempt)
            save_terminal_result(order_id, "FAILED", attempt)
            publish(
                channel,
                EVENT_EXCHANGE,
                "payment.failed",
                {
                    "order_id": order_id,
                    "attempt": attempt,
                    "reason": "max_retries_exceeded",
                },
            )
        return

    save_terminal_result(order_id, "SUCCEEDED", attempt)
    logger.info("Payment succeeded order=%s attempt=%s", order_id, attempt)
    publish(
        channel,
        EVENT_EXCHANGE,
        "payment.succeeded",
        {"order_id": order_id, "attempt": attempt, "paid_at": time.time()},
    )


def main():
    init_db()
    while True:
        try:
            connection = rabbit_connection()
            channel = connection.channel()
            declare_topology(channel)
            channel.basic_qos(prefetch_count=1)

            def callback(ch, method, properties, body):
                try:
                    payload = json.loads(body.decode("utf-8"))
                    logger.info("Payment received routing_key=%s body=%s", method.routing_key, payload)
                    process_payment(ch, payload)
                    ch.basic_ack(delivery_tag=method.delivery_tag)
                except Exception as exc:
                    logger.exception("Payment consumer error: %s", exc)
                    ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)

            channel.basic_consume(queue="payment.charge.q", on_message_callback=callback)
            logger.info("Payment consumer started")
            channel.start_consuming()
        except Exception as exc:
            logger.exception("Payment service crashed: %s", exc)
            time.sleep(2)


if __name__ == "__main__":
    main()
