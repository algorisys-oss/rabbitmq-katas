import pika
from src.amqp_client import get_channel


def publish_to_node(queue: str = "cluster-queue", message: str = "cluster message") -> bool:
    channel = get_channel()
    channel.queue_declare(queue=queue, durable=True)
    channel.basic_publish(
        exchange="",
        routing_key=queue,
        body=message,
        properties=pika.BasicProperties(delivery_mode=pika.DeliveryMode.Persistent),
    )
    channel.close()
    return True


def setup_federation(upstream_uri: str = "amqp://guest:guest@localhost:5672", exchange: str = "federated") -> dict:
    """Stub for federation setup. Actual federation requires rabbitmqctl or the management API."""
    import requests
    payload = {
        "value": {
            "uri": upstream_uri,
            "exchange": exchange,
        },
    }
    try:
        resp = requests.put(
            "http://localhost:15672/api/parameters/federation-upstream/%2f/my-upstream",
            json=payload,
            auth=("guest", "guest"),
        )
        return {"status": resp.status_code, "ok": resp.ok}
    except Exception as e:
        return {"error": str(e)}
