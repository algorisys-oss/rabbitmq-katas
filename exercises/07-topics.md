# 07 — topics

[Previous: 06-routing](06-routing.md) | [Next: 08-request-reply](08-request-reply.md)

## objective

Use a **topic exchange** with wildcard binding patterns to route messages based on multi-segment routing keys, enabling flexible hierarchical routing without creating a binding for every possible key.

## technical explanation

A **topic exchange** routes messages by matching the routing key against binding patterns that can contain wildcards. The routing key must be a **dot-separated list of words** (e.g., `"order.created.us"`), and binding patterns use two wildcard tokens:

- `*` (star) — matches **exactly one word** in that position.
- `#` (hash) — matches **zero or more words**.

### key concepts

- **Routing key format** — dot-separated words. Each segment between dots is a "word". Example: `"sensor.temperature.building-a.floor-3"` has four words.
- **Binding pattern** — the string used when binding a queue to the topic exchange. Can include `*` and `#` wildcards.
- **`*` wildcard** — substitutes for exactly one word. `"order.*.us"` matches `"order.created.us"` and `"order.cancelled.us"` but not `"order.created"` or `"order.created.us.east"`.
- **`#` wildcard** — substitutes for zero or more words. `"order.#"` matches `"order"`, `"order.created"`, `"order.created.us"`, and `"order.created.us.east"`.
- **Degenerate cases** — a binding of `"#"` alone matches every routing key (behaves like a fanout). A binding with no wildcards (e.g., `"order.created.us"`) behaves like a direct exchange for that key.

### how it works

```
Producer
  |
  |  routing_key = "order.created.us"
  v
[topic exchange: events]
  |              |               |
  | pattern=     | pattern=      | pattern=
  | "order.#"    | "order.*.us"  | "#"
  v              v               v
[q_orders]     [q_us_orders]    [q_audit]
```

In this diagram, the message `"order.created.us"` matches all three patterns, so it is delivered to all three queues. A message with `"order.created.eu"` would match `"order.#"` and `"#"` but not `"order.*.us"`.

### pattern matching examples

| routing key | `order.#` | `order.*.us` | `*.created.*` | `#` |
|-------------|-----------|-------------|---------------|-----|
| `order.created.us` | yes | yes | yes | yes |
| `order.created.eu` | yes | no | yes | yes |
| `order.cancelled.us` | yes | yes | no | yes |
| `order.created` | yes | no | no | yes |
| `order` | yes | no | no | yes |
| `payment.created.us` | no | no | yes | yes |

## getting started

### 1. declare the exchange via management API

```bash
curl -u guest:guest -X PUT http://localhost:15672/api/exchanges/%2f/events \
  -H "content-type: application/json" \
  -d '{"type":"topic","durable":true}'
```

### 2. inspect bindings

```bash
# list all bindings
docker compose exec rabbitmq rabbitmqctl list_bindings source_name routing_key destination_name

# via management API
curl -s -u guest:guest http://localhost:15672/api/exchanges/%2f/events/bindings/source | python3 -m json.tool
```

### 3. management UI

Open http://localhost:15672, go to **Exchanges > events**. Use the "Publish message" section to test different routing keys and observe which queues receive messages.

## live coding

### elixir (amqp library)

```bash
cd elixir/rabbitmq-katas
iex -S mix
```

#### producer

```elixir
{:ok, conn} = AMQP.Connection.open("amqp://guest:guest@localhost:5672")
{:ok, chan} = AMQP.Channel.open(conn)

AMQP.Exchange.declare(chan, "events", :topic, durable: true)

events = [
  {"order.created.us", "US order #1001"},
  {"order.created.eu", "EU order #1002"},
  {"order.cancelled.us", "US cancellation #1001"},
  {"payment.completed.us", "Payment for #1001"},
  {"inventory.low.us", "Widget stock below threshold"},
  {"order.created.us.east", "US-East order #1003"},
]

for {key, body} <- events do
  AMQP.Basic.publish(chan, "events", key, body)
  IO.puts("sent [#{key}]: #{body}")
end

AMQP.Connection.close(conn)
```

#### consumer — all orders (order.#)

```elixir
{:ok, conn} = AMQP.Connection.open("amqp://guest:guest@localhost:5672")
{:ok, chan} = AMQP.Channel.open(conn)

AMQP.Exchange.declare(chan, "events", :topic, durable: true)
{:ok, %{queue: q}} = AMQP.Queue.declare(chan, "", exclusive: true)

AMQP.Queue.bind(chan, q, "events", routing_key: "order.#")

AMQP.Basic.consume(chan, q, nil, no_ack: true)

IO.puts("waiting for order.# messages...")

receive_loop = fn loop ->
  receive do
    {:basic_deliver, payload, %{routing_key: key}} ->
      IO.puts("[order.#] #{key}: #{payload}")
      loop.(loop)
    _ ->
      loop.(loop)
  end
end

receive_loop.(receive_loop)
```

#### consumer — US-specific events (*.*.us)

```elixir
{:ok, conn} = AMQP.Connection.open("amqp://guest:guest@localhost:5672")
{:ok, chan} = AMQP.Channel.open(conn)

AMQP.Exchange.declare(chan, "events", :topic, durable: true)
{:ok, %{queue: q}} = AMQP.Queue.declare(chan, "", exclusive: true)

AMQP.Queue.bind(chan, q, "events", routing_key: "*.*.us")

AMQP.Basic.consume(chan, q, nil, no_ack: true)

IO.puts("waiting for *.*.us messages...")

receive_loop = fn loop ->
  receive do
    {:basic_deliver, payload, %{routing_key: key}} ->
      IO.puts("[*.*.us] #{key}: #{payload}")
      loop.(loop)
    _ ->
      loop.(loop)
  end
end

receive_loop.(receive_loop)
```

#### consumer — full audit log (#)

```elixir
{:ok, conn} = AMQP.Connection.open("amqp://guest:guest@localhost:5672")
{:ok, chan} = AMQP.Channel.open(conn)

AMQP.Exchange.declare(chan, "events", :topic, durable: true)
{:ok, %{queue: q}} = AMQP.Queue.declare(chan, "", exclusive: true)

AMQP.Queue.bind(chan, q, "events", routing_key: "#")

AMQP.Basic.consume(chan, q, nil, no_ack: true)

IO.puts("waiting for all messages (#)...")

receive_loop = fn loop ->
  receive do
    {:basic_deliver, payload, %{routing_key: key}} ->
      IO.puts("[#] #{key}: #{payload}")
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
npx tsx src/topics.ts
```

#### producer

```typescript
import amqplib from "amqplib";

const conn = await amqplib.connect("amqp://guest:guest@localhost:5672");
const ch = await conn.createChannel();

const exchange = "events";
await ch.assertExchange(exchange, "topic", { durable: true });

const events: [string, string][] = [
  ["order.created.us", "US order #1001"],
  ["order.created.eu", "EU order #1002"],
  ["order.cancelled.us", "US cancellation #1001"],
  ["payment.completed.us", "Payment for #1001"],
  ["inventory.low.us", "Widget stock below threshold"],
  ["order.created.us.east", "US-East order #1003"],
];

for (const [key, body] of events) {
  ch.publish(exchange, key, Buffer.from(body));
  console.log(`sent [${key}]: ${body}`);
}

setTimeout(() => conn.close(), 500);
```

#### consumer — all orders (order.#)

```typescript
import amqplib from "amqplib";

const conn = await amqplib.connect("amqp://guest:guest@localhost:5672");
const ch = await conn.createChannel();

const exchange = "events";
await ch.assertExchange(exchange, "topic", { durable: true });

const { queue } = await ch.assertQueue("", { exclusive: true });
await ch.bindQueue(queue, exchange, "order.#");

console.log("waiting for order.# messages...");

ch.consume(queue, (msg) => {
  if (msg) {
    console.log(`[order.#] ${msg.fields.routingKey}: ${msg.content.toString()}`);
  }
}, { noAck: true });
```

#### consumer — US-specific events (*.*.us)

```typescript
import amqplib from "amqplib";

const conn = await amqplib.connect("amqp://guest:guest@localhost:5672");
const ch = await conn.createChannel();

const exchange = "events";
await ch.assertExchange(exchange, "topic", { durable: true });

const { queue } = await ch.assertQueue("", { exclusive: true });
await ch.bindQueue(queue, exchange, "*.*.us");

console.log("waiting for *.*.us messages...");

ch.consume(queue, (msg) => {
  if (msg) {
    console.log(`[*.*.us] ${msg.fields.routingKey}: ${msg.content.toString()}`);
  }
}, { noAck: true });
```

### python (pika)

```bash
cd python/rabbitmq-katas
source .venv/bin/activate
python3
```

#### producer

```python
import pika

connection = pika.BlockingConnection(pika.ConnectionParameters("localhost"))
channel = connection.channel()

channel.exchange_declare(exchange="events", exchange_type="topic", durable=True)

events = [
    ("order.created.us", "US order #1001"),
    ("order.created.eu", "EU order #1002"),
    ("order.cancelled.us", "US cancellation #1001"),
    ("payment.completed.us", "Payment for #1001"),
    ("inventory.low.us", "Widget stock below threshold"),
    ("order.created.us.east", "US-East order #1003"),
]

for key, body in events:
    channel.basic_publish(exchange="events", routing_key=key, body=body)
    print(f"sent [{key}]: {body}")

connection.close()
```

#### consumer — all orders (order.#)

```python
import pika

connection = pika.BlockingConnection(pika.ConnectionParameters("localhost"))
channel = connection.channel()

channel.exchange_declare(exchange="events", exchange_type="topic", durable=True)

result = channel.queue_declare(queue="", exclusive=True)
queue_name = result.method.queue

channel.queue_bind(exchange="events", queue=queue_name, routing_key="order.#")

print("waiting for order.# messages...")

def callback(ch, method, properties, body):
    print(f"[order.#] {method.routing_key}: {body.decode()}")

channel.basic_consume(queue=queue_name, on_message_callback=callback, auto_ack=True)
channel.start_consuming()
```

#### consumer — US-specific events (*.*.us)

```python
import pika

connection = pika.BlockingConnection(pika.ConnectionParameters("localhost"))
channel = connection.channel()

channel.exchange_declare(exchange="events", exchange_type="topic", durable=True)

result = channel.queue_declare(queue="", exclusive=True)
queue_name = result.method.queue

channel.queue_bind(exchange="events", queue=queue_name, routing_key="*.*.us")

print("waiting for *.*.us messages...")

def callback(ch, method, properties, body):
    print(f"[*.*.us] {method.routing_key}: {body.decode()}")

channel.basic_consume(queue=queue_name, on_message_callback=callback, auto_ack=True)
channel.start_consuming()
```

## validation

1. Start three consumers: `order.#`, `*.*.us`, and `#`.
2. Publish the six events listed in the producer code.
3. Verify expected delivery:

| routing key | `order.#` | `*.*.us` | `#` |
|-------------|-----------|----------|-----|
| `order.created.us` | yes | yes | yes |
| `order.created.eu` | yes | no | yes |
| `order.cancelled.us` | yes | yes | yes |
| `payment.completed.us` | no | yes | yes |
| `inventory.low.us` | no | yes | yes |
| `order.created.us.east` | yes | no | yes |

4. Confirm counts:

```bash
docker compose exec rabbitmq rabbitmqctl list_bindings source_name routing_key destination_name
docker compose exec rabbitmq rabbitmqctl list_queues name messages
```

## failure modes and tradeoffs

| scenario | what happens | mitigation |
|----------|-------------|------------|
| No pattern matches the routing key | Message is silently discarded, same as direct exchange. | Use an alternate exchange to capture unroutable messages. Or add a `#` consumer as a catch-all. |
| Using `#` everywhere | Every queue gets every message. You have reinvented fanout with extra overhead. | Only use `#` for audit/debug consumers. Be intentional about patterns. |
| Routing key with trailing dot (`"order.created."`) | The trailing dot creates an empty final word. `"order.*"` will not match it since `*` matches one word and the empty string counts as a word. Behavior can be surprising. | Validate routing keys before publishing. Never use leading or trailing dots. |
| Very long routing keys | Maximum routing key length is **255 bytes**. Publishing with a longer key will cause a channel error. | Keep segments short and meaningful. Monitor key lengths if they come from user input. |
| Performance under high binding count | Topic exchange is slightly slower than direct exchange because it performs pattern matching against all bindings. With thousands of bindings this can be measurable. | For simple, finite key sets, prefer direct exchange. Use topic only when you need wildcard flexibility. |

> **Tip:** Keep routing key segments **meaningful and hierarchical**. A good convention is `<entity>.<event>.<region>` or `<domain>.<severity>.<source>`. This makes wildcard patterns intuitive and predictable.

> **Caution:** Topic exchange is slightly slower than direct exchange due to pattern matching overhead. For high-throughput scenarios with a small, fixed set of routing keys, direct exchange is more efficient.

> **Note:** The maximum routing key length is **255 bytes** (not characters). This is an AMQP protocol limit enforced by the broker. Exceeding it will close the channel with an error.

## stretch goal

Design a **multi-region event routing system** with the following routing key format:

```
<service>.<event>.<region>.<environment>
```

Example keys: `"auth.login.us.prod"`, `"payment.failed.eu.staging"`, `"order.created.ap.prod"`.

Create the following consumers:

1. **All production events**: pattern `#.prod`
2. **All auth events across all regions**: pattern `auth.#`
3. **All failures in EU**: pattern `*.failed.eu.*`
4. **Everything** (audit): pattern `#`

Publish 15 messages with varied keys. Verify each consumer gets the correct subset. Then try to break it: publish a key with 5 segments and see which patterns still match. Discuss whether `#.prod` matches `"order.created.us.prod"` (it does, because `#` absorbs the first three words).
