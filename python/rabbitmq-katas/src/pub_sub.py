from src.amqp_client import get_channel


def publish_event(exchange: str = "events", message: str = "event-payload") -> bool:
    channel = get_channel()
    channel.exchange_declare(exchange=exchange, exchange_type="fanout", durable=True)
    channel.basic_publish(exchange=exchange, routing_key="", body=message)
    channel.close()
    return True


def subscribe(exchange: str = "events") -> str | None:
    channel = get_channel()
    channel.exchange_declare(exchange=exchange, exchange_type="fanout", durable=True)
    result = channel.queue_declare(queue="", exclusive=True)
    queue_name = result.method.queue
    channel.queue_bind(queue=queue_name, exchange=exchange)
    method, properties, body = channel.basic_get(queue=queue_name, auto_ack=True)
    channel.close()
    return body.decode() if body else None
