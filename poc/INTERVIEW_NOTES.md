# Interview Notes

## One-paragraph answer

I chose RabbitMQ because the exercise describes a transactional e-commerce workflow that needs asynchronous processing, retries, and service decoupling more than a large-scale event streaming platform. RabbitMQ is a strong fit for command-style messaging such as `inventory.reserve` and `payment.charge`, while also supporting event fan-out for `order.confirmed` and `payment.failed`. It gives me acknowledgements, dead-lettering, flexible routing, and operational simplicity for this use case.

## Why not Kafka first

Kafka is excellent for event streaming, replay, partitioned logs, and large analytics pipelines. I would consider it later if the company wants a broader event platform. For the specific exercise, RabbitMQ solves the immediate pain points more directly and with less operational overhead.

## Why not ActiveMQ

ActiveMQ is a capable broker, especially in JMS-centric enterprise environments. The exercise context is cloud-native microservices on Docker and Kubernetes, so RabbitMQ feels like a clearer and more practical fit for the target architecture.

## Technical points to mention

- Atomic outbox transaction in order creation (order row + first command intent in one commit).
- At-least-once delivery with state-guarded order transitions to ignore duplicate/late events.
- Retry with a retry queue plus dead-letter routing for payment commands.
- Notification and analytics on separate queues to isolate non-critical workloads.
- Payment idempotency persisted in SQLite, so restart does not lose terminal payment outcomes.
- Inventory race conditions must still be handled in the inventory service data layer.

## Evidence point

- Run `python scripts/experiment_report.py --requests 100 --concurrency 20 --settle-seconds 20` and show the generated latency and status summary in the interview.
