import uuid
import pika
from src.amqp_client import get_channel


# ---------------------------------------------------------------------------
# Order Pipeline (topic exchange with DLX)
# ---------------------------------------------------------------------------


def setup_order_pipeline() -> bool:
    channel = get_channel()

    # Main topic exchange for order events
    channel.exchange_declare(exchange="orders", exchange_type="topic", durable=True)

    # DLX for failed order processing
    channel.exchange_declare(exchange="orders.dlx", exchange_type="fanout", durable=True)
    channel.queue_declare(queue="orders.dead-letters", durable=True)
    channel.queue_bind(queue="orders.dead-letters", exchange="orders.dlx")

    # Per-stage queues bound to routing key patterns
    for stage in ("validation", "payment", "shipping"):
        queue = f"orders.{stage}"
        channel.queue_declare(
            queue=queue,
            durable=True,
            arguments={
                "x-dead-letter-exchange": "orders.dlx",
            },
        )
        channel.queue_bind(queue=queue, exchange="orders", routing_key=f"order.{stage}.#")

    channel.close()
    return True


def publish_order(routing_key: str, message: str) -> bool:
    channel = get_channel()
    channel.basic_publish(
        exchange="orders",
        routing_key=routing_key,
        body=message,
        properties=pika.BasicProperties(delivery_mode=2),
    )
    channel.close()
    return True


# ---------------------------------------------------------------------------
# Notification Retry (priority queue + DLX retry loop + poison queue)
# ---------------------------------------------------------------------------


def setup_notification_retry() -> bool:
    channel = get_channel()

    # Retry exchange routes expired messages back to main queue
    channel.exchange_declare(exchange="notifications.retry", exchange_type="direct", durable=True)

    # Poison queue for messages that exceed max retries
    channel.queue_declare(queue="notifications.poison", durable=True)

    # Retry wait queue — messages sit here until TTL expires, then DLX back
    channel.queue_declare(
        queue="notifications.retry-wait",
        durable=True,
        arguments={
            "x-message-ttl": 5000,
            "x-dead-letter-exchange": "notifications.retry",
            "x-dead-letter-routing-key": "notifications",
        },
    )

    # Main notifications queue with priority and DLX to retry-wait
    channel.queue_declare(
        queue="notifications",
        durable=True,
        arguments={
            "x-max-priority": 10,
            "x-dead-letter-exchange": "",
            "x-dead-letter-routing-key": "notifications.retry-wait",
        },
    )

    channel.queue_bind(
        queue="notifications",
        exchange="notifications.retry",
        routing_key="notifications",
    )

    channel.close()
    return True


def send_notification(queue: str, message: str, priority: int) -> bool:
    channel = get_channel()
    channel.basic_publish(
        exchange="",
        routing_key=queue,
        body=message,
        properties=pika.BasicProperties(
            priority=priority,
            delivery_mode=2,
        ),
    )
    channel.close()
    return True


# ---------------------------------------------------------------------------
# Image Processing (work queue with reply-to)
# ---------------------------------------------------------------------------


def setup_image_pipeline() -> bool:
    channel = get_channel()

    channel.queue_declare(
        queue="image-jobs",
        durable=True,
        arguments={
            "x-max-length": 1000,
        },
    )

    channel.queue_declare(queue="image-results", durable=True)

    channel.close()
    return True


def submit_image_job(message: str, reply_to: str) -> str:
    channel = get_channel()
    correlation_id = str(uuid.uuid4())

    channel.basic_publish(
        exchange="",
        routing_key="image-jobs",
        body=message,
        properties=pika.BasicProperties(
            reply_to=reply_to,
            correlation_id=correlation_id,
            delivery_mode=2,
        ),
    )

    channel.close()
    return correlation_id


# ---------------------------------------------------------------------------
# Audit Log (fanout exchange with multiple consumers including a stream)
# ---------------------------------------------------------------------------


def setup_audit_collector() -> bool:
    channel = get_channel()

    channel.exchange_declare(exchange="audit", exchange_type="fanout", durable=True)

    # Classic queue for real-time alerting
    channel.queue_declare(queue="audit.alerts", durable=True)
    channel.queue_bind(queue="audit.alerts", exchange="audit")

    # Classic queue for analytics processing
    channel.queue_declare(queue="audit.analytics", durable=True)
    channel.queue_bind(queue="audit.analytics", exchange="audit")

    # Stream queue for long-term retention / replay
    channel.queue_declare(
        queue="audit.stream",
        durable=True,
        arguments={
            "x-queue-type": "stream",
        },
    )
    channel.queue_bind(queue="audit.stream", exchange="audit")

    channel.close()
    return True


def publish_audit_event(message: str) -> bool:
    channel = get_channel()
    channel.basic_publish(
        exchange="audit",
        routing_key="",
        body=message,
        properties=pika.BasicProperties(delivery_mode=2),
    )
    channel.close()
    return True


# ---------------------------------------------------------------------------
# Delayed Scheduler (TTL + DLX delay queues)
# ---------------------------------------------------------------------------

DELAY_TIERS = [
    ("5s", 5_000),
    ("30s", 30_000),
    ("60s", 60_000),
]


def setup_delayed_scheduler() -> bool:
    channel = get_channel()

    # Target exchange receives messages after delay expires
    channel.exchange_declare(exchange="scheduled.target", exchange_type="direct", durable=True)

    # Delay tiers
    for label, ttl in DELAY_TIERS:
        delay_queue = f"scheduled.delay.{label}"
        channel.queue_declare(
            queue=delay_queue,
            durable=True,
            arguments={
                "x-message-ttl": ttl,
                "x-dead-letter-exchange": "scheduled.target",
            },
        )

    # Ready queue receives messages after their delay expires
    channel.queue_declare(queue="scheduled.ready", durable=True)
    channel.queue_bind(queue="scheduled.ready", exchange="scheduled.target", routing_key="ready")

    channel.close()
    return True


def schedule_task(message: str, delay_queue: str, routing_key: str) -> bool:
    channel = get_channel()
    channel.basic_publish(
        exchange="",
        routing_key=delay_queue,
        body=message,
        properties=pika.BasicProperties(
            delivery_mode=2,
            headers={
                "x-dead-letter-routing-key": routing_key,
            },
        ),
    )
    channel.close()
    return True
