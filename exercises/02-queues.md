# 02 — queues

[Previous: 01 — fundamentals](01-fundamentals.md) | [Next: 03 — exchanges and bindings](03-exchanges-and-bindings.md)

## objective

Declare queues with different properties (durable, auto-delete, exclusive, arguments), inspect their state with CLI tools and the management API, and understand the rules around idempotent declaration.

## technical explanation

### queue declaration

When you declare a queue, you tell the broker to create it if it does not exist. Declaration is **idempotent** — declaring a queue that already exists with the **same** parameters is a harmless no-op. Declaring it with **different** parameters raises a channel-level `PRECONDITION_FAILED` error and the channel closes.

### queue properties

| property | type | default | meaning |
|----------|------|---------|---------|
| `durable` | bool | `false` | survives broker restart (queue metadata is persisted to disk) |
| `auto_delete` | bool | `false` | deleted automatically when the **last** consumer disconnects |
| `exclusive` | bool | `false` | scoped to the declaring connection — only that connection can consume from it, and it is deleted when the connection closes |
| `arguments` | table | `{}` | optional key-value pairs for advanced features (TTL, max length, dead-letter exchange, queue type, etc.) |

### durable vs persistent

Durability is a **queue** property — it determines whether the queue definition survives a broker restart. Message **persistence** is a separate, per-message property (`delivery_mode=2`). A durable queue with non-persistent messages will survive a restart, but its messages will not. For full durability you need both:

1. `durable: true` on the queue
2. `delivery_mode: 2` (persistent) on each message

### auto-delete queues

An auto-delete queue is removed once it has had at least one consumer and then all consumers disconnect. It is **not** removed if it has never had a consumer — a common source of confusion. Use case: temporary work queues that should be cleaned up when the worker pool shuts down.

### exclusive queues

An exclusive queue is visible only to the connection that declared it. Other connections cannot consume, purge, or delete it. When the declaring connection closes (or drops), the queue is deleted — even if it is marked durable. Use case: per-client reply queues in RPC patterns.

### queue arguments (x-arguments)

Arguments are set at declaration time and cannot be changed afterward. Common arguments:

| argument | purpose |
|----------|---------|
| `x-message-ttl` | per-queue message TTL in milliseconds |
| `x-max-length` | maximum number of messages before head-drop or reject-publish |
| `x-max-length-bytes` | maximum total body size in bytes |
| `x-dead-letter-exchange` | exchange to route rejected/expired messages to |
| `x-dead-letter-routing-key` | override routing key for dead-lettered messages |
| `x-queue-type` | `classic`, `quorum`, or `stream` |
| `x-expires` | delete the queue if unused for this many milliseconds |

### idempotent declaration — the rules

| existing queue params | new declaration params | result |
|-----------------------|-----------------------|--------|
| match | match | no-op, returns queue info |
| differ in any property | any | `PRECONDITION_FAILED` (406), channel closes |
| queue does not exist | any | queue is created |

## getting started

### inspect queues with rabbitmqctl

```bash
# list queues with useful columns
docker compose exec rabbitmq rabbitmqctl list_queues \
  name messages consumers durable auto_delete arguments

# detailed info for a single queue
docker compose exec rabbitmq rabbitmqctl list_queues \
  name messages_ready messages_unacknowledged consumers memory state
```

### inspect queues with the management API

```bash
# list all queues in the default vhost
curl -s -u guest:guest http://localhost:15672/api/queues/%2f | python3 -m json.tool

# single queue detail
curl -s -u guest:guest http://localhost:15672/api/queues/%2f/my-queue | python3 -m json.tool

# delete a queue
curl -s -u guest:guest -X DELETE http://localhost:15672/api/queues/%2f/my-queue
```

### management UI

Go to [http://localhost:15672/#/queues](http://localhost:15672/#/queues). Click on any queue name to see its properties, message rates, bindings, and to publish/get messages manually.

## live coding

### elixir

```bash
cd elixir/rabbitmq-katas
iex -S mix
```

```elixir
{:ok, conn} = AMQP.Connection.open("amqp://guest:guest@localhost:5672")
{:ok, chan} = AMQP.Channel.open(conn)

# --- durable queue ---
{:ok, %{queue: "tasks"}} = AMQP.Queue.declare(chan, "tasks", durable: true)

# --- auto-delete queue ---
{:ok, %{queue: "temp-work"}} = AMQP.Queue.declare(chan, "temp-work", auto_delete: true)

# --- exclusive queue (server-generated name) ---
{:ok, %{queue: exclusive_name}} = AMQP.Queue.declare(chan, "", exclusive: true)
IO.puts("Exclusive queue: #{exclusive_name}")
# something like amq.gen-XkZ7...

# --- queue with arguments ---
{:ok, _} = AMQP.Queue.declare(chan, "capped",
  durable: true,
  arguments: [
    {"x-max-length", :long, 1000},
    {"x-message-ttl", :long, 60_000}
  ]
)

# --- inspect queue state ---
{:ok, %{message_count: count, consumer_count: consumers}} =
  AMQP.Queue.declare(chan, "tasks", durable: true, passive: true)
IO.puts("tasks: #{count} messages, #{consumers} consumers")

# --- idempotent: same params = no-op ---
{:ok, _} = AMQP.Queue.declare(chan, "tasks", durable: true)
# works fine

# --- conflict: different params = error ---
try do
  AMQP.Queue.declare(chan, "tasks", durable: false)
rescue
  e -> IO.puts("Expected error: #{inspect(e)}")
end
# the channel is now closed — you must open a new one

{:ok, chan} = AMQP.Channel.open(conn)

# --- delete a queue ---
{:ok, %{message_count: _}} = AMQP.Queue.delete(chan, "temp-work")

# --- purge all messages from a queue ---
{:ok, %{message_count: _}} = AMQP.Queue.purge(chan, "tasks")

AMQP.Channel.close(chan)
AMQP.Connection.close(conn)
```

### node.js

```bash
cd nodejs/rabbitmq-katas
npx tsx
```

```javascript
const amqplib = require("amqplib");

async function main() {
  const conn = await amqplib.connect("amqp://guest:guest@localhost:5672");
  const ch = await conn.createChannel();

  // --- durable queue ---
  const tasks = await ch.assertQueue("tasks", { durable: true });
  console.log("tasks:", tasks);

  // --- auto-delete queue ---
  await ch.assertQueue("temp-work", { autoDelete: true });

  // --- exclusive queue (server-generated name) ---
  const exclusive = await ch.assertQueue("", { exclusive: true });
  console.log("Exclusive queue:", exclusive.queue);

  // --- queue with arguments ---
  await ch.assertQueue("capped", {
    durable: true,
    arguments: {
      "x-max-length": 1000,
      "x-message-ttl": 60000,
    },
  });

  // --- check a queue exists (passive declare) ---
  const info = await ch.checkQueue("tasks");
  console.log(`tasks: ${info.messageCount} messages, ${info.consumerCount} consumers`);

  // --- idempotent: same params = no-op ---
  await ch.assertQueue("tasks", { durable: true });
  // works fine

  // --- conflict: different params = error ---
  try {
    await ch.assertQueue("tasks", { durable: false });
  } catch (err) {
    console.log("Expected error:", err.message);
    // channel is now closed — create a new one
  }

  const ch2 = await conn.createChannel();

  // --- delete a queue ---
  await ch2.deleteQueue("temp-work");

  // --- purge messages ---
  await ch2.purgeQueue("tasks");

  await ch2.close();
  await conn.close();
}

main();
```

### python

```bash
cd python/rabbitmq-katas
source .venv/bin/activate
python3
```

```python
import pika

connection = pika.BlockingConnection(
    pika.ConnectionParameters(host="localhost", port=5672,
                              credentials=pika.PlainCredentials("guest", "guest"))
)
channel = connection.channel()

# --- durable queue ---
result = channel.queue_declare(queue="tasks", durable=True)
print(f"tasks: {result.method.message_count} messages, {result.method.consumer_count} consumers")

# --- auto-delete queue ---
channel.queue_declare(queue="temp-work", auto_delete=True)

# --- exclusive queue (server-generated name) ---
result = channel.queue_declare(queue="", exclusive=True)
exclusive_name = result.method.queue
print(f"Exclusive queue: {exclusive_name}")

# --- queue with arguments ---
channel.queue_declare(
    queue="capped",
    durable=True,
    arguments={
        "x-max-length": 1000,
        "x-message-ttl": 60000,
    }
)

# --- passive declare (check existence) ---
result = channel.queue_declare(queue="tasks", durable=True, passive=True)
print(f"tasks: {result.method.message_count} messages")

# --- idempotent: same params = no-op ---
channel.queue_declare(queue="tasks", durable=True)
# works fine

# --- conflict: different params = error ---
try:
    channel.queue_declare(queue="tasks", durable=False)
except pika.exceptions.ChannelClosedByBroker as e:
    print(f"Expected error: {e}")
    # channel is now closed — open a new one
    channel = connection.channel()

# --- delete a queue ---
channel.queue_delete(queue="temp-work")

# --- purge messages ---
channel.queue_purge(queue="tasks")

channel.close()
connection.close()
```

## validation

After running the examples:

```bash
# verify queue state
docker compose exec rabbitmq rabbitmqctl list_queues \
  name durable auto_delete arguments messages

# expected output (roughly):
# tasks        true   false  []                                    0
# capped       true   false  [{"x-max-length",1000},...]           0
# the exclusive and auto-delete queues should be gone

# verify via management API
curl -s -u guest:guest http://localhost:15672/api/queues/%2f/capped | python3 -m json.tool
# look for "arguments":{"x-max-length":1000,"x-message-ttl":60000}
```

## failure modes and tradeoffs

| failure | symptom | mitigation |
|---------|---------|------------|
| parameter mismatch on redeclare | `PRECONDITION_FAILED` — channel closes | delete the queue and recreate, or use `passive: true` to check without asserting |
| exclusive queue on wrong connection | `RESOURCE_LOCKED` — cannot consume | exclusive queues are connection-scoped; only the declaring connection can use them |
| durable queue without persistent messages | messages lost on broker restart | set `delivery_mode: 2` on every message that must survive a restart |
| auto-delete with zero consumers | queue persists indefinitely if no consumer ever attached | auto-delete triggers only after the consumer count drops from >= 1 to 0 |
| x-max-length head-drop | oldest messages silently discarded when limit is reached | use `x-overflow: reject-publish` if you prefer back-pressure over data loss |

> **Caution**: Changing queue properties (durable, arguments, etc.) requires deleting and recreating the queue. There is no ALTER QUEUE — RabbitMQ is not a relational database. Plan your queue properties before going to production.

> **Tip**: Always declare queues on both the producer and consumer side. If the producer starts first and the queue does not exist, messages will be lost (or returned if using the mandatory flag). If the consumer starts first and the queue does not exist, it will fail. Declaring on both sides makes startup order irrelevant.

> **Note**: Exclusive queues are deleted when the declaring connection closes — even if the queue is marked durable. Durability does not override exclusivity.

## stretch goal

1. Declare a queue with `x-max-length: 5`. Publish 10 messages to it. Then use `rabbitmqctl list_queues name messages` to confirm only 5 remain (the newest 5 — head-drop is the default overflow strategy).

2. Declare the same queue again but with `x-overflow: reject-publish` and observe what happens when you try to publish beyond the limit. In Elixir and Node.js, enable publisher confirms first to see the `nack`.

```bash
# quick check from the management API
curl -s -u guest:guest \
  "http://localhost:15672/api/queues/%2f/capped" | python3 -c "
import sys, json
q = json.load(sys.stdin)
print(f\"messages: {q['messages']}, max-length: {q['arguments'].get('x-max-length', 'not set')}\")
"
```
