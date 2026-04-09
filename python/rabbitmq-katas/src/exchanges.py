from src.amqp_client import get_channel


def declare_direct(exchange: str = "direct-exchange") -> bool:
    channel = get_channel()
    channel.exchange_declare(exchange=exchange, exchange_type="direct", durable=True)
    channel.close()
    return True


def declare_fanout(exchange: str = "fanout-exchange") -> bool:
    channel = get_channel()
    channel.exchange_declare(exchange=exchange, exchange_type="fanout", durable=True)
    channel.close()
    return True


def declare_topic(exchange: str = "topic-exchange") -> bool:
    channel = get_channel()
    channel.exchange_declare(exchange=exchange, exchange_type="topic", durable=True)
    channel.close()
    return True


def declare_headers(exchange: str = "headers-exchange") -> bool:
    channel = get_channel()
    channel.exchange_declare(exchange=exchange, exchange_type="headers", durable=True)
    channel.close()
    return True


def bind(exchange: str = "direct-exchange", queue: str = "my-queue", routing_key: str = "") -> bool:
    channel = get_channel()
    channel.queue_declare(queue=queue, durable=True)
    channel.queue_bind(queue=queue, exchange=exchange, routing_key=routing_key)
    channel.close()
    return True


def unbind(exchange: str = "direct-exchange", queue: str = "my-queue", routing_key: str = "") -> bool:
    channel = get_channel()
    channel.queue_unbind(queue=queue, exchange=exchange, routing_key=routing_key)
    channel.close()
    return True
