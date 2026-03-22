import json
import logging
import os
import time

import pika

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("notification-service")

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "localhost")
EVENT_EXCHANGE = "event.exchange"


def rabbit_connection():
    params = pika.ConnectionParameters(host=RABBITMQ_HOST, heartbeat=30)
    while True:
        try:
            return pika.BlockingConnection(params)
        except Exception as exc:
            logger.warning("RabbitMQ unavailable yet: %s", exc)
            time.sleep(2)


def main():
    while True:
        try:
            connection = rabbit_connection()
            channel = connection.channel()
            channel.exchange_declare(exchange=EVENT_EXCHANGE, exchange_type="topic", durable=True)
            channel.queue_declare(queue="notification.events.q", durable=True)
            for routing_key in ["order.confirmed", "order.cancelled", "payment.failed"]:
                channel.queue_bind(queue="notification.events.q", exchange=EVENT_EXCHANGE, routing_key=routing_key)
            channel.basic_qos(prefetch_count=5)

            def callback(ch, method, properties, body):
                try:
                    payload = json.loads(body.decode("utf-8"))
                    logger.info("Notification received event=%s body=%s", method.routing_key, payload)
                    time.sleep(0.2)
                    ch.basic_ack(delivery_tag=method.delivery_tag)
                except Exception as exc:
                    logger.exception("Notification consumer error: %s", exc)
                    ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)

            channel.basic_consume(queue="notification.events.q", on_message_callback=callback)
            logger.info("Notification consumer started")
            channel.start_consuming()
        except Exception as exc:
            logger.exception("Notification service crashed: %s", exc)
            time.sleep(2)


if __name__ == "__main__":
    main()
