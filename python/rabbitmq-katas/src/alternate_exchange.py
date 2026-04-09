from src.amqp_client import get_channel


def setup_alternate(
    exchange: str = "main-exchange",
    alternate_exchange: str = "alt-exchange",
    alt_queue: str = "unroutable-messages",
) -> bool:
    channel = get_channel()

    channel.exchange_declare(exchange=alternate_exchange, exchange_type="fanout", durable=True)
    channel.queue_declare(queue=alt_queue, durable=True)
    channel.queue_bind(queue=alt_queue, exchange=alternate_exchange)

    channel.exchange_declare(
        exchange=exchange,
        exchange_type="direct",
        durable=True,
        arguments={"alternate-exchange": alternate_exchange},
    )
    channel.close()
    return True


def consume_unroutable(alt_queue: str = "unroutable-messages") -> str | None:
    channel = get_channel()
    channel.queue_declare(queue=alt_queue, durable=True)
    method, properties, body = channel.basic_get(queue=alt_queue, auto_ack=True)
    channel.close()
    return body.decode() if body else None
