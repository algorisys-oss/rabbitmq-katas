# 03 — exchanges and bindings

[Previous: 02 — queues](02-queues.md) | [Next: 04 — work queues](04-work-queues.md)

## objective

Understand the four exchange types (direct, fanout, topic, headers), create exchanges and bindings, and route messages from producers to queues using routing keys and binding keys.

## technical explanation

### what is an exchange?

An exchange is a routing agent. Producers never publish directly to a queue — they publish to an exchange with a **routing key**. The exchange examines the routing key (and sometimes message headers) and uses its **bindings** to decide which queue(s) receive a copy of the message.

### the four exchange types

| type | routing logic | routing key used? | use case |
|------|--------------|-------------------|----------|
| **direct** | exact match between routing key and binding key | yes | point-to-point, task routing by name |
| **fanout** | broadcast to all bound queues | ignored | pub/sub, event broadcasting |
| **topic** | pattern match with `*` (one word) and `#` (zero or more words) | yes, dot-delimited | hierarchical routing (`logs.error.payment`) |
| **headers** | match against message headers (not the routing key) | ignored | multi-attribute routing without string manipulation |

### the default exchange

Every vhost has a pre-declared exchange with an empty name (`""`). It is a **direct** exchange. Every queue is automatically bound to it with a binding key equal to the queue name. You cannot delete, rebind, or alter it. When you call `sendToQueue` or `basic_publish(exchange="", routing_key="my-queue")`, you are using this exchange.

### binding keys vs routing keys

- **Routing key**: set by the producer at publish time. A string attached to the message.
- **Binding key**: set when you create a binding between an exchange and a queue. The exchange compares the routing key against its bindings to decide where to route.

For **direct** exchanges, the routing key must exactly equal the binding key. For **topic** exchanges, the binding key can contain wildcards. For **fanout** exchanges, the binding key is ignored entirely. For **headers** exchanges, routing is based on a header table match, not the routing key.

### exchange properties

| property | meaning |
|----------|---------|
| `durable` | survives broker restart |
| `auto_delete` | deleted when the last queue unbinds from it |
| `internal` | cannot be published to directly; used for exchange-to-exchange bindings |
| `arguments` | optional x-arguments (e.g., `alternate-exchange`) |

### exchange-to-exchange bindings

RabbitMQ extends AMQP 0-9-1 with exchange-to-exchange bindings. You can bind an exchange to another exchange — the source exchange routes to the destination exchange, which then routes to queues. This enables complex routing topologies without modifying producers.

## getting started

### inspect exchanges and bindings with rabbitmqctl

```bash
# list all exchanges
docker compose exec rabbitmq rabbitmqctl list_exchanges name type durable auto_delete

# list all bindings (source exchange -> destination queue/exchange)
docker compose exec rabbitmq rabbitmqctl list_bindings source_name source_kind \
  destination_name destination_kind routing_key
```

### management API

```bash
# list exchanges
curl -s -u guest:guest http://localhost:15672/api/exchanges/%2f | python3 -m json.tool

# list bindings for a specific queue
curl -s -u guest:guest http://localhost:15672/api/queues/%2f/my-queue/bindings | python3 -m json.tool

# create an exchange via the API
curl -s -u guest:guest -X PUT http://localhost:15672/api/exchanges/%2f/my-exchange \
  -H "content-type: application/json" \
  -d '{"type":"direct","durable":true}'

# create a binding via the API
curl -s -u guest:guest -X POST \
  http://localhost:15672/api/bindings/%2f/e/my-exchange/q/my-queue \
  -H "content-type: application/json" \
  -d '{"routing_key":"my-key"}'

# delete an exchange
curl -s -u guest:guest -X DELETE http://localhost:15672/api/exchanges/%2f/my-exchange
```

### management UI

Go to [http://localhost:15672/#/exchanges](http://localhost:15672/#/exchanges). You will see the default system exchanges (`amq.direct`, `amq.fanout`, `amq.topic`, `amq.headers`, `amq.match`, and the unnamed default exchange). Click on any exchange to see its bindings, publish test messages, or add new bindings.

## live coding

### elixir

```bash
cd elixir/rabbitmq-katas
iex -S mix
```

```elixir
{:ok, conn} = AMQP.Connection.open("amqp://guest:guest@localhost:5672")
{:ok, chan} = AMQP.Channel.open(conn)

# =====================
# DIRECT EXCHANGE
# =====================
:ok = AMQP.Exchange.declare(chan, "ex.direct.logs", :direct, durable: true)

{:ok, _} = AMQP.Queue.declare(chan, "q.logs.error", durable: true)
{:ok, _} = AMQP.Queue.declare(chan, "q.logs.info", durable: true)

:ok = AMQP.Queue.bind(chan, "q.logs.error", "ex.direct.logs", routing_key: "error")
:ok = AMQP.Queue.bind(chan, "q.logs.info", "ex.direct.logs", routing_key: "info")

# publish with routing key "error" — goes only to q.logs.error
AMQP.Basic.publish(chan, "ex.direct.logs", "error", "disk full")
# publish with routing key "info" — goes only to q.logs.info
AMQP.Basic.publish(chan, "ex.direct.logs", "info", "user logged in")

# =====================
# FANOUT EXCHANGE
# =====================
:ok = AMQP.Exchange.declare(chan, "ex.fanout.events", :fanout, durable: true)

{:ok, _} = AMQP.Queue.declare(chan, "q.events.email", durable: true)
{:ok, _} = AMQP.Queue.declare(chan, "q.events.audit", durable: true)

# binding key is ignored for fanout — but the API still requires the argument
:ok = AMQP.Queue.bind(chan, "q.events.email", "ex.fanout.events")
:ok = AMQP.Queue.bind(chan, "q.events.audit", "ex.fanout.events")

# this message goes to BOTH queues
AMQP.Basic.publish(chan, "ex.fanout.events", "", "user.signup happened")

# =====================
# TOPIC EXCHANGE
# =====================
:ok = AMQP.Exchange.declare(chan, "ex.topic.logs", :topic, durable: true)

{:ok, _} = AMQP.Queue.declare(chan, "q.all-errors", durable: true)
{:ok, _} = AMQP.Queue.declare(chan, "q.payment-all", durable: true)

# *.error matches "payment.error", "auth.error", etc.
:ok = AMQP.Queue.bind(chan, "q.all-errors", "ex.topic.logs", routing_key: "*.error")
# payment.# matches "payment.error", "payment.info", "payment.audit.detailed"
:ok = AMQP.Queue.bind(chan, "q.payment-all", "ex.topic.logs", routing_key: "payment.#")

AMQP.Basic.publish(chan, "ex.topic.logs", "payment.error", "charge failed")
# ^ goes to BOTH q.all-errors and q.payment-all

AMQP.Basic.publish(chan, "ex.topic.logs", "auth.error", "bad password")
# ^ goes to q.all-errors only

AMQP.Basic.publish(chan, "ex.topic.logs", "payment.info", "charge succeeded")
# ^ goes to q.payment-all only

# =====================
# HEADERS EXCHANGE
# =====================
:ok = AMQP.Exchange.declare(chan, "ex.headers.notifications", :headers, durable: true)

{:ok, _} = AMQP.Queue.declare(chan, "q.urgent-email", durable: true)

:ok = AMQP.Queue.bind(chan, "q.urgent-email", "ex.headers.notifications",
  arguments: [
    {"x-match", :longstr, "all"},       # all headers must match
    {"priority", :longstr, "high"},
    {"channel", :longstr, "email"}
  ]
)

# this message matches (both headers present and matching)
AMQP.Basic.publish(chan, "ex.headers.notifications", "", "server on fire",
  headers: [{"priority", :longstr, "high"}, {"channel", :longstr, "email"}]
)

# this does NOT match (priority is "low")
AMQP.Basic.publish(chan, "ex.headers.notifications", "", "disk 80% full",
  headers: [{"priority", :longstr, "low"}, {"channel", :longstr, "email"}]
)

# verify
:timer.sleep(200)
{:ok, %{message_count: n}} = AMQP.Queue.declare(chan, "q.urgent-email", durable: true, passive: true)
IO.puts("q.urgent-email has #{n} message(s)")  # should be 1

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

  // =====================
  // DIRECT EXCHANGE
  // =====================
  await ch.assertExchange("ex.direct.logs", "direct", { durable: true });
  await ch.assertQueue("q.logs.error", { durable: true });
  await ch.assertQueue("q.logs.info", { durable: true });
  await ch.bindQueue("q.logs.error", "ex.direct.logs", "error");
  await ch.bindQueue("q.logs.info", "ex.direct.logs", "info");

  ch.publish("ex.direct.logs", "error", Buffer.from("disk full"));
  ch.publish("ex.direct.logs", "info", Buffer.from("user logged in"));

  // =====================
  // FANOUT EXCHANGE
  // =====================
  await ch.assertExchange("ex.fanout.events", "fanout", { durable: true });
  await ch.assertQueue("q.events.email", { durable: true });
  await ch.assertQueue("q.events.audit", { durable: true });
  await ch.bindQueue("q.events.email", "ex.fanout.events", "");
  await ch.bindQueue("q.events.audit", "ex.fanout.events", "");

  ch.publish("ex.fanout.events", "", Buffer.from("user.signup happened"));

  // =====================
  // TOPIC EXCHANGE
  // =====================
  await ch.assertExchange("ex.topic.logs", "topic", { durable: true });
  await ch.assertQueue("q.all-errors", { durable: true });
  await ch.assertQueue("q.payment-all", { durable: true });
  await ch.bindQueue("q.all-errors", "ex.topic.logs", "*.error");
  await ch.bindQueue("q.payment-all", "ex.topic.logs", "payment.#");

  ch.publish("ex.topic.logs", "payment.error", Buffer.from("charge failed"));
  ch.publish("ex.topic.logs", "auth.error", Buffer.from("bad password"));
  ch.publish("ex.topic.logs", "payment.info", Buffer.from("charge succeeded"));

  // =====================
  // HEADERS EXCHANGE
  // =====================
  await ch.assertExchange("ex.headers.notifications", "headers", { durable: true });
  await ch.assertQueue("q.urgent-email", { durable: true });
  await ch.bindQueue("q.urgent-email", "ex.headers.notifications", "", {
    "x-match": "all",
    priority: "high",
    channel: "email",
  });

  ch.publish("ex.headers.notifications", "", Buffer.from("server on fire"), {
    headers: { priority: "high", channel: "email" },
  });

  ch.publish("ex.headers.notifications", "", Buffer.from("disk 80% full"), {
    headers: { priority: "low", channel: "email" },
  });

  // verify
  await new Promise((r) => setTimeout(r, 200));
  const info = await ch.checkQueue("q.urgent-email");
  console.log(`q.urgent-email has ${info.messageCount} message(s)`); // should be 1

  await ch.close();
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
import time

connection = pika.BlockingConnection(
    pika.ConnectionParameters(host="localhost", port=5672,
                              credentials=pika.PlainCredentials("guest", "guest"))
)
channel = connection.channel()

# =====================
# DIRECT EXCHANGE
# =====================
channel.exchange_declare(exchange="ex.direct.logs", exchange_type="direct", durable=True)
channel.queue_declare(queue="q.logs.error", durable=True)
channel.queue_declare(queue="q.logs.info", durable=True)
channel.queue_bind(queue="q.logs.error", exchange="ex.direct.logs", routing_key="error")
channel.queue_bind(queue="q.logs.info", exchange="ex.direct.logs", routing_key="info")

channel.basic_publish(exchange="ex.direct.logs", routing_key="error", body="disk full")
channel.basic_publish(exchange="ex.direct.logs", routing_key="info", body="user logged in")

# =====================
# FANOUT EXCHANGE
# =====================
channel.exchange_declare(exchange="ex.fanout.events", exchange_type="fanout", durable=True)
channel.queue_declare(queue="q.events.email", durable=True)
channel.queue_declare(queue="q.events.audit", durable=True)
channel.queue_bind(queue="q.events.email", exchange="ex.fanout.events")
channel.queue_bind(queue="q.events.audit", exchange="ex.fanout.events")

channel.basic_publish(exchange="ex.fanout.events", routing_key="", body="user.signup happened")

# =====================
# TOPIC EXCHANGE
# =====================
channel.exchange_declare(exchange="ex.topic.logs", exchange_type="topic", durable=True)
channel.queue_declare(queue="q.all-errors", durable=True)
channel.queue_declare(queue="q.payment-all", durable=True)
channel.queue_bind(queue="q.all-errors", exchange="ex.topic.logs", routing_key="*.error")
channel.queue_bind(queue="q.payment-all", exchange="ex.topic.logs", routing_key="payment.#")

channel.basic_publish(exchange="ex.topic.logs", routing_key="payment.error", body="charge failed")
channel.basic_publish(exchange="ex.topic.logs", routing_key="auth.error", body="bad password")
channel.basic_publish(exchange="ex.topic.logs", routing_key="payment.info", body="charge succeeded")

# =====================
# HEADERS EXCHANGE
# =====================
channel.exchange_declare(exchange="ex.headers.notifications", exchange_type="headers", durable=True)
channel.queue_declare(queue="q.urgent-email", durable=True)
channel.queue_bind(
    queue="q.urgent-email",
    exchange="ex.headers.notifications",
    arguments={"x-match": "all", "priority": "high", "channel": "email"},
)

# matching headers
channel.basic_publish(
    exchange="ex.headers.notifications",
    routing_key="",
    body="server on fire",
    properties=pika.BasicProperties(
        headers={"priority": "high", "channel": "email"}
    ),
)

# non-matching headers
channel.basic_publish(
    exchange="ex.headers.notifications",
    routing_key="",
    body="disk 80% full",
    properties=pika.BasicProperties(
        headers={"priority": "low", "channel": "email"}
    ),
)

# verify
time.sleep(0.2)
result = channel.queue_declare(queue="q.urgent-email", durable=True, passive=True)
print(f"q.urgent-email has {result.method.message_count} message(s)")  # should be 1

channel.close()
connection.close()
```

## validation

```bash
# verify exchanges exist
docker compose exec rabbitmq rabbitmqctl list_exchanges name type durable

# verify bindings
docker compose exec rabbitmq rabbitmqctl list_bindings source_name destination_name routing_key

# verify message distribution
docker compose exec rabbitmq rabbitmqctl list_queues name messages

# expected:
# q.logs.error      1
# q.logs.info       1
# q.events.email    1
# q.events.audit    1
# q.all-errors      2    (payment.error + auth.error)
# q.payment-all     2    (payment.error + payment.info)
# q.urgent-email    1    (only the matching-headers message)

# management API — check bindings for the topic exchange
curl -s -u guest:guest http://localhost:15672/api/exchanges/%2f/ex.topic.logs/bindings/source \
  | python3 -m json.tool
```

## failure modes and tradeoffs

| failure | symptom | mitigation |
|---------|---------|------------|
| publish to nonexistent exchange | channel closes with `NOT_FOUND` | always declare exchanges before publishing, or use passive checks |
| routing key does not match any binding | message silently dropped | use an alternate exchange to capture unroutable messages (exercise 13) |
| binding key typo on topic exchange | messages routed to wrong queues or nowhere | use `rabbitmqctl list_bindings` to audit, add tests for routing topology |
| headers exchange `x-match: all` too strict | messages never match | start with `x-match: any` during development, tighten in production |
| exchange type mismatch on redeclare | `PRECONDITION_FAILED`, channel closes | same idempotent rules as queues — type and properties must match exactly |

> **Tip**: Use the default exchange for simple point-to-point messaging. When you need routing (by severity, by service, by topic hierarchy), switch to a named exchange with the appropriate type.

> **Caution**: The headers exchange has measurable performance overhead compared to direct and topic exchanges. It must inspect message headers (arbitrary key-value pairs) rather than a single routing key string. Use it only when multi-attribute routing is genuinely needed — for most use cases, a well-designed topic key is sufficient and faster.

## stretch goal

1. Create an exchange-to-exchange binding: declare a `fanout` exchange that fans out to a `topic` exchange, which in turn routes to specific queues. Publish one message and verify it arrives in the correct queues through two levels of routing.

2. Use the management API to explore the routing topology you built:

```bash
# list all bindings where the source is your fanout exchange
curl -s -u guest:guest \
  http://localhost:15672/api/exchanges/%2f/ex.fanout.events/bindings/source \
  | python3 -m json.tool

# trace a message's path using the management UI's "Publish message" feature
# on the exchange page — it shows which queues would receive the message
```

3. Declare an exchange with `alternate-exchange` set to a fanout exchange bound to a `q.unroutable` queue. Publish a message with a routing key that matches nothing — verify it lands in `q.unroutable`.
