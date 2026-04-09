import pika
from src.amqp_client import get_channel


def declare_priority(queue: str = "priority-queue", max_priority: int = 10) -> dict:
    channel = get_channel()
    result = channel.queue_declare(
        queue=queue,
        durable=True,
        arguments={"x-max-priority": max_priority},
    )
    channel.close()
    return {"queue": result.method.queue, "max_priority": max_priority}


def publish_with_priority(queue: str = "priority-queue", message: str = "important", priority: int = 5) -> bool:
    channel = get_channel()
    channel.queue_declare(queue=queue, durable=True, arguments={"x-max-priority": 10})
    props = pika.BasicProperties(priority=priority)
    channel.basic_publish(exchange="", routing_key=queue, body=message, properties=props)
    channel.close()
    return True
