import pika
from src.amqp_client import get_channel


def declare_quorum(queue: str = "quorum-queue") -> dict:
    channel = get_channel()
    result = channel.queue_declare(
        queue=queue,
        durable=True,
        arguments={"x-queue-type": "quorum"},
    )
    channel.close()
    return {"queue": result.method.queue, "type": "quorum"}


def publish(queue: str = "quorum-queue", message: str = "quorum message") -> bool:
    channel = get_channel()
    channel.queue_declare(queue=queue, durable=True, arguments={"x-queue-type": "quorum"})
    channel.basic_publish(
        exchange="",
        routing_key=queue,
        body=message,
        properties=pika.BasicProperties(delivery_mode=pika.DeliveryMode.Persistent),
    )
    channel.close()
    return True


def consume(queue: str = "quorum-queue") -> str | None:
    channel = get_channel()
    channel.queue_declare(queue=queue, durable=True, arguments={"x-queue-type": "quorum"})
    method, properties, body = channel.basic_get(queue=queue, auto_ack=True)
    channel.close()
    return body.decode() if body else None
