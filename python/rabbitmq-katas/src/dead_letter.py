from src.amqp_client import get_channel


def setup_dlx(
    queue: str = "work-queue",
    dlx_exchange: str = "dlx-exchange",
    dlx_queue: str = "dead-letters",
) -> bool:
    channel = get_channel()

    channel.exchange_declare(exchange=dlx_exchange, exchange_type="fanout", durable=True)
    channel.queue_declare(queue=dlx_queue, durable=True)
    channel.queue_bind(queue=dlx_queue, exchange=dlx_exchange)

    channel.queue_declare(
        queue=queue,
        durable=True,
        arguments={
            "x-dead-letter-exchange": dlx_exchange,
        },
    )
    channel.close()
    return True


def consume_dead_letters(dlx_queue: str = "dead-letters") -> str | None:
    channel = get_channel()
    channel.queue_declare(queue=dlx_queue, durable=True)
    method, properties, body = channel.basic_get(queue=dlx_queue, auto_ack=True)
    channel.close()
    return body.decode() if body else None
