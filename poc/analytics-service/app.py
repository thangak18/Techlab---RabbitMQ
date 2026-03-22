import json
import logging
import os
import time

import pika

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("analytics-service")

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "localhost")
EVENT_EXCHANGE = "event.exchange"
ANALYTICS_DELAY_SECONDS = float(os.getenv("ANALYTICS_DELAY_SECONDS", "2.0"))


def rabbit_connection():
    # heartbeat phải lớn hơn thời gian xử lý tối đa (ANALYTICS_DELAY_SECONDS)
    params = pika.ConnectionParameters(host=RABBITMQ_HOST, heartbeat=120)
    while True:
        try:
            return pika.BlockingConnection(params)
        except Exception as exc:
            logger.warning("RabbitMQ unavailable yet: %s", exc)
            time.sleep(2)


_connection = None  # module-level reference for callback


def main():
    global _connection
    while True:
        try:
            _connection = rabbit_connection()
            channel = _connection.channel()
            channel.exchange_declare(exchange=EVENT_EXCHANGE, exchange_type="topic", durable=True)
            channel.queue_declare(queue="analytics.events.q", durable=True)
            channel.queue_bind(queue="analytics.events.q", exchange=EVENT_EXCHANGE, routing_key="#")
            channel.basic_qos(prefetch_count=1)

            def callback(ch, method, properties, body):
                try:
                    payload = json.loads(body.decode("utf-8"))
                    logger.info("Analytics received event=%s body=%s", method.routing_key, payload)
                    # Dùng connection.sleep() thay time.sleep() để heartbeat vẫn được gửi
                    _connection.sleep(ANALYTICS_DELAY_SECONDS)
                    ch.basic_ack(delivery_tag=method.delivery_tag)
                except Exception as exc:
                    logger.exception("Analytics consumer error: %s", exc)
                    ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)

            channel.basic_consume(queue="analytics.events.q", on_message_callback=callback)
            logger.info("Analytics consumer started")
            channel.start_consuming()
        except Exception as exc:
            logger.exception("Analytics service crashed: %s", exc)
            time.sleep(2)


if __name__ == "__main__":
    main()
