import json
import logging
import os
import threading
import time

import pika

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("inventory-service")

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "localhost")
COMMAND_EXCHANGE = "command.exchange"
EVENT_EXCHANGE = "event.exchange"

stock = {"sku-1": 500, "sku-2": 200, "sku-3": 100}
reserved_by_order = {}
lock = threading.Lock()


def rabbit_connection():
    params = pika.ConnectionParameters(host=RABBITMQ_HOST, heartbeat=30)
    while True:
        try:
            return pika.BlockingConnection(params)
        except Exception as exc:
            logger.warning("RabbitMQ unavailable yet: %s", exc)
            time.sleep(2)


def declare_topology(channel):
    channel.exchange_declare(exchange=COMMAND_EXCHANGE, exchange_type="direct", durable=True)
    channel.exchange_declare(exchange=EVENT_EXCHANGE, exchange_type="topic", durable=True)
    channel.queue_declare(queue="inventory.commands.q", durable=True)
    channel.queue_bind(queue="inventory.commands.q", exchange=COMMAND_EXCHANGE, routing_key="inventory.reserve")
    channel.queue_bind(queue="inventory.commands.q", exchange=COMMAND_EXCHANGE, routing_key="inventory.release")


def publish_event(channel, routing_key: str, payload: dict):
    channel.basic_publish(
        exchange=EVENT_EXCHANGE,
        routing_key=routing_key,
        body=json.dumps(payload),
        properties=pika.BasicProperties(delivery_mode=2, content_type="application/json"),
    )


def handle_reserve(channel, payload):
    order_id = payload["order_id"]
    product_id = payload["product_id"]
    quantity = int(payload["quantity"])
    with lock:
        if order_id in reserved_by_order:
            publish_event(channel, "inventory.reserved", payload)
            return
        available = stock.get(product_id, 0)
        if available >= quantity:
            stock[product_id] = available - quantity
            reserved_by_order[order_id] = {"product_id": product_id, "quantity": quantity}
            logger.info("Reserved inventory order=%s remaining=%s", order_id, stock[product_id])
            publish_event(
                channel,
                "inventory.reserved",
                {"order_id": order_id, "product_id": product_id, "quantity": quantity},
            )
        else:
            logger.info("Inventory rejected order=%s available=%s", order_id, available)
            publish_event(
                channel,
                "inventory.rejected",
                {
                    "order_id": order_id,
                    "product_id": product_id,
                    "quantity": quantity,
                    "available": available,
                    "reason": "insufficient_stock",
                },
            )


def handle_release(payload):
    order_id = payload["order_id"]
    with lock:
        reservation = reserved_by_order.pop(order_id, None)
        if not reservation:
            return
        product_id = reservation["product_id"]
        quantity = reservation["quantity"]
        stock[product_id] = stock.get(product_id, 0) + quantity
        logger.info("Released inventory order=%s restored=%s", order_id, stock[product_id])


def main():
    while True:
        try:
            connection = rabbit_connection()
            channel = connection.channel()
            declare_topology(channel)
            channel.basic_qos(prefetch_count=1)

            def callback(ch, method, properties, body):
                try:
                    payload = json.loads(body.decode("utf-8"))
                    logger.info("Inventory received routing_key=%s body=%s", method.routing_key, payload)
                    if method.routing_key == "inventory.reserve":
                        handle_reserve(ch, payload)
                    elif method.routing_key == "inventory.release":
                        handle_release(payload)
                    ch.basic_ack(delivery_tag=method.delivery_tag)
                except Exception as exc:
                    logger.exception("Inventory consumer error: %s", exc)
                    ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)

            channel.basic_consume(queue="inventory.commands.q", on_message_callback=callback)
            logger.info("Inventory consumer started")
            channel.start_consuming()
        except Exception as exc:
            logger.exception("Inventory service crashed: %s", exc)
            time.sleep(2)


if __name__ == "__main__":
    main()
