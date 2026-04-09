import pika
from src.amqp_client import get_channel


def publish_persistent(queue: str = "persistent-queue", message: str = "durable message") -> bool:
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


def declare_durable_queue(queue: str = "durable-data") -> dict:
    channel = get_channel()
    result = channel.queue_declare(queue=queue, durable=True)
    channel.close()
    return {"queue": result.method.queue, "durable": True}
