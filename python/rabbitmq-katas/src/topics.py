from src.amqp_client import get_channel


def publish_topic(exchange: str = "topic-logs", routing_key: str = "kern.info", message: str = "topic message") -> bool:
    channel = get_channel()
    channel.exchange_declare(exchange=exchange, exchange_type="topic", durable=True)
    channel.basic_publish(exchange=exchange, routing_key=routing_key, body=message)
    channel.close()
    return True


def subscribe_pattern(exchange: str = "topic-logs", pattern: str = "kern.*", queue: str = "topic-sub") -> str | None:
    channel = get_channel()
    channel.exchange_declare(exchange=exchange, exchange_type="topic", durable=True)
    channel.queue_declare(queue=queue, durable=True)
    channel.queue_bind(queue=queue, exchange=exchange, routing_key=pattern)
    method, properties, body = channel.basic_get(queue=queue, auto_ack=True)
    channel.close()
    return body.decode() if body else None
