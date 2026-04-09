from src.amqp_client import get_channel


def publish(queue: str = "hello", message: str = "Hello, RabbitMQ!") -> bool:
    channel = get_channel()
    channel.queue_declare(queue=queue, durable=True)
    channel.basic_publish(exchange="", routing_key=queue, body=message)
    channel.close()
    return True


def consume(queue: str = "hello") -> str | None:
    channel = get_channel()
    channel.queue_declare(queue=queue, durable=True)
    method, properties, body = channel.basic_get(queue=queue, auto_ack=True)
    channel.close()
    return body.decode() if body else None


def list_queues() -> list[dict]:
    import requests
    resp = requests.get(
        "http://localhost:15672/api/queues",
        auth=("guest", "guest"),
    )
    resp.raise_for_status()
    return [{"name": q["name"], "messages": q.get("messages", 0)} for q in resp.json()]
