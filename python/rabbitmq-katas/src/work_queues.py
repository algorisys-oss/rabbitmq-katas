import pika
from src.amqp_client import get_channel


def publish_task(queue: str = "tasks", message: str = "task-payload") -> bool:
    channel = get_channel()
    channel.queue_declare(queue=queue, durable=True)
    channel.basic_publish(
        exchange="",
        routing_key=queue,
        body=message,
        properties=pika.BasicProperties(delivery_mode=pika.DeliveryMode.Persistent),
    )
    channel.close()
    return True


def start_worker(queue: str = "tasks", prefetch_count: int = 1) -> str | None:
    channel = get_channel()
    channel.queue_declare(queue=queue, durable=True)
    channel.basic_qos(prefetch_count=prefetch_count)
    method, properties, body = channel.basic_get(queue=queue, auto_ack=False)
    if method:
        channel.basic_ack(delivery_tag=method.delivery_tag)
        channel.close()
        return body.decode()
    channel.close()
    return None
