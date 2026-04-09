import os
import pika

_connection: pika.BlockingConnection | None = None


def get_connection() -> pika.BlockingConnection:
    global _connection
    if _connection is None or _connection.is_closed:
        amqp_url = os.environ.get("AMQP_URL", "amqp://guest:guest@localhost:5672")
        params = pika.URLParameters(amqp_url)
        _connection = pika.BlockingConnection(params)
    return _connection


def get_channel() -> pika.adapters.blocking_connection.BlockingChannel:
    connection = get_connection()
    return connection.channel()


def close_connection() -> None:
    global _connection
    if _connection and not _connection.is_closed:
        _connection.close()
    _connection = None
