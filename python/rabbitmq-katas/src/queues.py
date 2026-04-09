from src.amqp_client import get_channel


def declare(queue: str = "my-queue") -> dict:
    channel = get_channel()
    result = channel.queue_declare(queue=queue)
    channel.close()
    return {"queue": result.method.queue, "message_count": result.method.message_count}


def declare_durable(queue: str = "durable-queue") -> dict:
    channel = get_channel()
    result = channel.queue_declare(queue=queue, durable=True)
    channel.close()
    return {"queue": result.method.queue, "durable": True}


def declare_exclusive() -> dict:
    channel = get_channel()
    result = channel.queue_declare(queue="", exclusive=True)
    queue_name = result.method.queue
    channel.close()
    return {"queue": queue_name, "exclusive": True}


def declare_with_args(queue: str = "args-queue", max_length: int = 100) -> dict:
    channel = get_channel()
    arguments = {"x-max-length": max_length}
    result = channel.queue_declare(queue=queue, arguments=arguments)
    channel.close()
    return {"queue": result.method.queue, "arguments": arguments}


def delete(queue: str = "my-queue") -> bool:
    channel = get_channel()
    channel.queue_delete(queue=queue)
    channel.close()
    return True


def purge(queue: str = "my-queue") -> bool:
    channel = get_channel()
    channel.queue_purge(queue=queue)
    channel.close()
    return True
