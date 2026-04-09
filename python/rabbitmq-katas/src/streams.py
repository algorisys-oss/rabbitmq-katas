import pika
from src.amqp_client import get_channel


def declare_stream(queue: str = "my-stream") -> dict:
    channel = get_channel()
    result = channel.queue_declare(
        queue=queue,
        durable=True,
        arguments={"x-queue-type": "stream"},
    )
    channel.close()
    return {"queue": result.method.queue, "type": "stream"}


def publish(queue: str = "my-stream", message: str = "stream event") -> bool:
    channel = get_channel()
    channel.queue_declare(queue=queue, durable=True, arguments={"x-queue-type": "stream"})
    channel.basic_publish(
        exchange="",
        routing_key=queue,
        body=message,
        properties=pika.BasicProperties(delivery_mode=pika.DeliveryMode.Persistent),
    )
    channel.close()
    return True


def consume_from_offset(queue: str = "my-stream", offset: str = "first") -> str | None:
    channel = get_channel()
    channel.queue_declare(queue=queue, durable=True, arguments={"x-queue-type": "stream"})
    channel.basic_qos(prefetch_count=1)
    channel.basic_consume(
        queue=queue,
        auto_ack=False,
        arguments={"x-stream-offset": offset},
    )
    method, properties, body = channel.basic_get(queue=queue, auto_ack=False)
    if method:
        channel.basic_ack(delivery_tag=method.delivery_tag)
        channel.close()
        return body.decode()
    channel.close()
    return None
