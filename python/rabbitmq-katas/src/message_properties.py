import pika
from src.amqp_client import get_channel


def publish_with_props(
    queue: str = "props-queue",
    message: str = "hello",
    content_type: str = "application/json",
    headers: dict | None = None,
) -> bool:
    channel = get_channel()
    channel.queue_declare(queue=queue, durable=True)
    props = pika.BasicProperties(
        content_type=content_type,
        headers=headers or {},
        delivery_mode=pika.DeliveryMode.Persistent,
    )
    channel.basic_publish(exchange="", routing_key=queue, body=message, properties=props)
    channel.close()
    return True


def consume_with_props(queue: str = "props-queue") -> dict | None:
    channel = get_channel()
    channel.queue_declare(queue=queue, durable=True)
    method, properties, body = channel.basic_get(queue=queue, auto_ack=True)
    channel.close()
    if body is None:
        return None
    return {
        "body": body.decode(),
        "content_type": properties.content_type,
        "headers": dict(properties.headers) if properties.headers else {},
    }
