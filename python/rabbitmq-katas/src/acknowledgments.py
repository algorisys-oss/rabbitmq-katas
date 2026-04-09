import pika
from src.amqp_client import get_channel


def publish_confirmed(queue: str = "ack-queue", message: str = "confirmed message") -> bool:
    channel = get_channel()
    channel.confirm_delivery()
    channel.queue_declare(queue=queue, durable=True)
    channel.basic_publish(
        exchange="",
        routing_key=queue,
        body=message,
        properties=pika.BasicProperties(delivery_mode=pika.DeliveryMode.Persistent),
        mandatory=True,
    )
    channel.close()
    return True


def consume_with_ack(queue: str = "ack-queue") -> str | None:
    channel = get_channel()
    channel.queue_declare(queue=queue, durable=True)
    method, properties, body = channel.basic_get(queue=queue, auto_ack=False)
    if method:
        channel.basic_ack(delivery_tag=method.delivery_tag)
        channel.close()
        return body.decode()
    channel.close()
    return None
