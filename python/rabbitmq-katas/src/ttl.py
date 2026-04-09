import pika
from src.amqp_client import get_channel


def publish_with_ttl(queue: str = "ttl-queue", message: str = "expiring", ttl_ms: int = 5000) -> bool:
    channel = get_channel()
    channel.queue_declare(queue=queue, durable=True)
    props = pika.BasicProperties(expiration=str(ttl_ms))
    channel.basic_publish(exchange="", routing_key=queue, body=message, properties=props)
    channel.close()
    return True


def declare_with_ttl(queue: str = "ttl-default-queue", ttl_ms: int = 10000) -> dict:
    channel = get_channel()
    result = channel.queue_declare(
        queue=queue,
        durable=True,
        arguments={"x-message-ttl": ttl_ms},
    )
    channel.close()
    return {"queue": result.method.queue, "ttl_ms": ttl_ms}
