from src.amqp_client import get_channel


def publish_with_key(exchange: str = "direct-logs", routing_key: str = "info", message: str = "log message") -> bool:
    channel = get_channel()
    channel.exchange_declare(exchange=exchange, exchange_type="direct", durable=True)
    channel.basic_publish(exchange=exchange, routing_key=routing_key, body=message)
    channel.close()
    return True


def bind_with_key(exchange: str = "direct-logs", queue: str = "info-logs", routing_key: str = "info") -> bool:
    channel = get_channel()
    channel.exchange_declare(exchange=exchange, exchange_type="direct", durable=True)
    channel.queue_declare(queue=queue, durable=True)
    channel.queue_bind(queue=queue, exchange=exchange, routing_key=routing_key)
    channel.close()
    return True


def consume_routed(queue: str = "info-logs") -> str | None:
    channel = get_channel()
    channel.queue_declare(queue=queue, durable=True)
    method, properties, body = channel.basic_get(queue=queue, auto_ack=True)
    channel.close()
    return body.decode() if body else None
