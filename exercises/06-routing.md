# 06 — routing

[Previous: 05-publish-subscribe](05-publish-subscribe.md) | [Next: 07-topics](07-topics.md)

## objective

Use a **direct exchange** with multiple binding keys to selectively route messages to specific queues, so that each consumer receives only the messages it cares about.

## technical explanation

A **direct exchange** routes a message to every queue whose **binding key** exactly matches the message's **routing key**. This is one step beyond fanout: instead of broadcasting everything to everyone, producers label each message and consumers subscribe only to the labels they want.

### key concepts

- **Routing key** — a string set by the producer when publishing. The direct exchange uses this to decide where the message goes.
- **Binding key** — a string set by the consumer when binding a queue to the exchange. A queue receives a message only when its binding key equals the routing key.
- **Multiple bindings, one queue** — a single queue can bind to the same exchange with several different binding keys. It will receive messages matching any of them.
- **Multiple queues, one key** — several queues can bind with the same key. The exchange copies the message to every matching queue (fanout within that key).
- **Exact string match** — direct exchange comparison is literal equality, not pattern matching. `"order.created"` does not match `"order.Created"` or `"order.created.us"`.

### how it works

```
Producer
  |
  |  routing_key = "error"
  v
[direct exchange: logs_direct]
  |          |           |
  | key=     | key=      | key=
  | "error"  | "warning" | "info"
  v          v           v
[q_error]  [q_warning]  [q_all]
                         (bound to "error", "warning", and "info")
```

In this diagram, a message published with `routing_key="error"` goes to both `q_error` and `q_all` (because `q_all` has a binding for `"error"`). A message with `routing_key="info"` only goes to `q_all`.

## getting started

### 1. declare the exchange and bindings via CLI

```bash
# declare a direct exchange
docker compose exec rabbitmq rabbitmqctl eval 'rabbit_exchange:declare({resource, <<"/">>, exchange, <<"logs_direct">>}, direct, true, false, false, []).'

# or use the management API
curl -u guest:guest -X PUT http://localhost:15672/api/exchanges/%2f/logs_direct \
  -H "content-type: application/json" \
  -d '{"type":"direct","durable":true}'
```

### 2. inspect existing bindings

```bash
# list all bindings — look for your exchange
docker compose exec rabbitmq rabbitmqctl list_bindings source_name routing_key destination_name

# filter via the management API
curl -s -u guest:guest http://localhost:15672/api/bindings/%2f | python3 -m json.tool
```

### 3. explore in the management UI

Open http://localhost:15672 and navigate to **Exchanges > logs_direct**. After you run the code below you will see the bindings listed under the exchange detail page. You can also publish a test message from the UI with a specific routing key and verify which queues receive it.

## live coding

### elixir (amqp library)

Start a REPL session:

```bash
cd elixir/rabbitmq-katas
iex -S mix
```

#### producer

```elixir
{:ok, conn} = AMQP.Connection.open("amqp://guest:guest@localhost:5672")
{:ok, chan} = AMQP.Channel.open(conn)

# declare a durable direct exchange
AMQP.Exchange.declare(chan, "logs_direct", :direct, durable: true)

# publish messages with different routing keys
AMQP.Basic.publish(chan, "logs_direct", "error", "disk full")
AMQP.Basic.publish(chan, "logs_direct", "warning", "memory at 80%")
AMQP.Basic.publish(chan, "logs_direct", "info", "user logged in")
AMQP.Basic.publish(chan, "logs_direct", "error", "connection refused")

IO.puts("published 4 messages with different severities")
```

#### consumer — errors only

```elixir
{:ok, conn} = AMQP.Connection.open("amqp://guest:guest@localhost:5672")
{:ok, chan} = AMQP.Channel.open(conn)

AMQP.Exchange.declare(chan, "logs_direct", :direct, durable: true)

# exclusive, auto-delete queue for this consumer
{:ok, %{queue: q}} = AMQP.Queue.declare(chan, "", exclusive: true)

# bind only to "error"
AMQP.Queue.bind(chan, q, "logs_direct", routing_key: "error")

AMQP.Basic.consume(chan, q, nil, no_ack: true)

receive_loop = fn loop ->
  receive do
    {:basic_deliver, payload, %{routing_key: key}} ->
      IO.puts("[error-consumer] #{key}: #{payload}")
      loop.(loop)
    _ ->
      loop.(loop)
  end
end

receive_loop.(receive_loop)
```

#### consumer — errors and warnings

```elixir
{:ok, conn} = AMQP.Connection.open("amqp://guest:guest@localhost:5672")
{:ok, chan} = AMQP.Channel.open(conn)

AMQP.Exchange.declare(chan, "logs_direct", :direct, durable: true)

{:ok, %{queue: q}} = AMQP.Queue.declare(chan, "", exclusive: true)

# bind to multiple keys on the same queue
AMQP.Queue.bind(chan, q, "logs_direct", routing_key: "error")
AMQP.Queue.bind(chan, q, "logs_direct", routing_key: "warning")

AMQP.Basic.consume(chan, q, nil, no_ack: true)

receive_loop = fn loop ->
  receive do
    {:basic_deliver, payload, %{routing_key: key}} ->
      IO.puts("[error+warning-consumer] #{key}: #{payload}")
      loop.(loop)
    _ ->
      loop.(loop)
  end
end

receive_loop.(receive_loop)
```

### node.js (amqplib)

```bash
cd nodejs/rabbitmq-katas
npx tsx src/routing.ts  # or paste into a REPL
```

#### producer

```typescript
import amqplib from "amqplib";

const conn = await amqplib.connect("amqp://guest:guest@localhost:5672");
const ch = await conn.createChannel();

const exchange = "logs_direct";
await ch.assertExchange(exchange, "direct", { durable: true });

const messages: [string, string][] = [
  ["error", "disk full"],
  ["warning", "memory at 80%"],
  ["info", "user logged in"],
  ["error", "connection refused"],
];

for (const [severity, body] of messages) {
  ch.publish(exchange, severity, Buffer.from(body));
  console.log(`sent [${severity}]: ${body}`);
}

setTimeout(() => conn.close(), 500);
```

#### consumer — errors only

```typescript
import amqplib from "amqplib";

const conn = await amqplib.connect("amqp://guest:guest@localhost:5672");
const ch = await conn.createChannel();

const exchange = "logs_direct";
await ch.assertExchange(exchange, "direct", { durable: true });

const { queue } = await ch.assertQueue("", { exclusive: true });
await ch.bindQueue(queue, exchange, "error");

console.log("waiting for error messages...");

ch.consume(queue, (msg) => {
  if (msg) {
    console.log(`[error-consumer] ${msg.fields.routingKey}: ${msg.content.toString()}`);
  }
}, { noAck: true });
```

#### consumer — errors and warnings

```typescript
import amqplib from "amqplib";

const conn = await amqplib.connect("amqp://guest:guest@localhost:5672");
const ch = await conn.createChannel();

const exchange = "logs_direct";
await ch.assertExchange(exchange, "direct", { durable: true });

const { queue } = await ch.assertQueue("", { exclusive: true });

// multiple bindings on one queue
await ch.bindQueue(queue, exchange, "error");
await ch.bindQueue(queue, exchange, "warning");

console.log("waiting for error and warning messages...");

ch.consume(queue, (msg) => {
  if (msg) {
    console.log(`[error+warning] ${msg.fields.routingKey}: ${msg.content.toString()}`);
  }
}, { noAck: true });
```

### python (pika)

```bash
cd python/rabbitmq-katas
source .venv/bin/activate
python3  # open a REPL
```

#### producer

```python
import pika

connection = pika.BlockingConnection(pika.ConnectionParameters("localhost"))
channel = connection.channel()

channel.exchange_declare(exchange="logs_direct", exchange_type="direct", durable=True)

messages = [
    ("error", "disk full"),
    ("warning", "memory at 80%"),
    ("info", "user logged in"),
    ("error", "connection refused"),
]

for severity, body in messages:
    channel.basic_publish(exchange="logs_direct", routing_key=severity, body=body)
    print(f"sent [{severity}]: {body}")

connection.close()
```

#### consumer — errors only

```python
import pika

connection = pika.BlockingConnection(pika.ConnectionParameters("localhost"))
channel = connection.channel()

channel.exchange_declare(exchange="logs_direct", exchange_type="direct", durable=True)

result = channel.queue_declare(queue="", exclusive=True)
queue_name = result.method.queue

channel.queue_bind(exchange="logs_direct", queue=queue_name, routing_key="error")

print("waiting for error messages...")

def callback(ch, method, properties, body):
    print(f"[error-consumer] {method.routing_key}: {body.decode()}")

channel.basic_consume(queue=queue_name, on_message_callback=callback, auto_ack=True)
channel.start_consuming()
```

#### consumer — errors and warnings

```python
import pika

connection = pika.BlockingConnection(pika.ConnectionParameters("localhost"))
channel = connection.channel()

channel.exchange_declare(exchange="logs_direct", exchange_type="direct", durable=True)

result = channel.queue_declare(queue="", exclusive=True)
queue_name = result.method.queue

# multiple bindings
channel.queue_bind(exchange="logs_direct", queue=queue_name, routing_key="error")
channel.queue_bind(exchange="logs_direct", queue=queue_name, routing_key="warning")

print("waiting for error and warning messages...")

def callback(ch, method, properties, body):
    print(f"[error+warning] {method.routing_key}: {body.decode()}")

channel.basic_consume(queue=queue_name, on_message_callback=callback, auto_ack=True)
channel.start_consuming()
```

## validation

1. Start two consumers in separate terminals: one bound only to `"error"`, another bound to `"error"` and `"warning"`.
2. Publish messages with routing keys `"error"`, `"warning"`, and `"info"`.
3. Verify the error-only consumer receives only the two error messages.
4. Verify the error+warning consumer receives the two error messages plus the one warning.
5. Verify that `"info"` messages are received by neither consumer (unless you add an info binding).

```bash
# confirm bindings exist
docker compose exec rabbitmq rabbitmqctl list_bindings source_name routing_key destination_name destination_kind

# check message counts per queue
docker compose exec rabbitmq rabbitmqctl list_queues name messages messages_ready messages_unacknowledged

# management API — bindings for the exchange
curl -s -u guest:guest http://localhost:15672/api/exchanges/%2f/logs_direct/bindings/source | python3 -m json.tool
```

## failure modes and tradeoffs

| scenario | what happens | mitigation |
|----------|-------------|------------|
| No queue matches the routing key | Message is **silently discarded**. The broker does not error or notify the producer. | Set an **alternate exchange** (`alternate-exchange` argument) to capture unroutable messages. See exercise 13. |
| Typo in routing key | Producer publishes `"eror"` instead of `"error"`. No binding matches, message lost. | Use constants or enums for routing keys in your code. Never pass raw strings from user input without validation. |
| Binding removed while consumer is running | New messages with that routing key stop arriving. Existing messages already in the queue are unaffected. | Monitor bindings in production. Use durable queues with explicit names for critical consumers. |
| Too many unique routing keys | Each unique binding key creates a binding entry in memory. Hundreds of thousands of bindings can increase memory usage and slow down routing. | If you need wildcard matching, use a **topic exchange** instead (exercise 07). |

> **Tip:** Direct exchange does an **exact string match** on the routing key. There is no case folding, no trimming, no pattern matching. `"Error"` does not match `"error"`.

> **Caution:** If no queue is bound with a matching routing key, the message is **silently discarded**. The producer receives no error. This is by design in AMQP. If you cannot afford to lose messages, configure an **alternate exchange** as a safety net.

## notes

- The **default exchange** (`""`) is a special direct exchange where every queue is automatically bound with a binding key equal to the queue name. When you publish to `""` with `routing_key="my-queue"`, the message goes directly to `my-queue`.
- You can unbind a queue from an exchange using `AMQP.Queue.unbind/4` (Elixir), `ch.unbindQueue()` (Node.js), or `channel.queue_unbind()` (Python). This is a runtime operation and takes effect immediately.
- Direct exchanges are the most efficient exchange type in RabbitMQ. If your routing needs are simple (finite, known set of keys), prefer direct over topic.

## stretch goal

Create a **log aggregation system** with three severity levels (`"error"`, `"warning"`, `"info"`) and three consumers:

1. A **critical alerts** consumer that listens only to `"error"`.
2. A **ops dashboard** consumer that listens to `"error"` and `"warning"`.
3. A **full audit log** consumer that listens to all three severities.

Publish 20 messages with randomly chosen severities. Verify each consumer received the correct subset. Then add a fourth severity (`"debug"`) and confirm it is silently discarded since no queue is bound to it. Finally, configure an **alternate exchange** (a fanout bound to a `dead_letters` queue) to capture the discarded debug messages.
