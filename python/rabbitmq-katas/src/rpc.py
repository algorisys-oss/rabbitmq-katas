import uuid
import pika
from src.amqp_client import get_channel


def call(queue: str = "rpc_queue", message: str = "ping") -> str | None:
    channel = get_channel()
    result = channel.queue_declare(queue="", exclusive=True)
    callback_queue = result.method.queue
    corr_id = str(uuid.uuid4())

    channel.basic_publish(
        exchange="",
        routing_key=queue,
        body=message,
        properties=pika.BasicProperties(
            reply_to=callback_queue,
            correlation_id=corr_id,
        ),
    )

    method, properties, body = channel.basic_get(queue=callback_queue, auto_ack=True)
    channel.close()
    return body.decode() if body else None


def start_server(queue: str = "rpc_queue") -> str | None:
    channel = get_channel()
    channel.queue_declare(queue=queue, durable=True)
    channel.basic_qos(prefetch_count=1)
    method, properties, body = channel.basic_get(queue=queue, auto_ack=False)
    if method and properties.reply_to:
        response = f"response:{body.decode()}"
        channel.basic_publish(
            exchange="",
            routing_key=properties.reply_to,
            body=response,
            properties=pika.BasicProperties(correlation_id=properties.correlation_id),
        )
        channel.basic_ack(delivery_tag=method.delivery_tag)
        channel.close()
        return response
    channel.close()
    return None
