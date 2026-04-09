# 05 — publish/subscribe

[Previous: 04 — work queues](04-work-queues.md) | [Next: 06 — routing](06-routing.md)

## objective

Use a fanout exchange to broadcast messages to multiple subscribers simultaneously. Each subscriber receives its own copy of every message via a temporary, exclusive queue.

## technical explanation

### the publish/subscribe pattern

In exercise 04 (work queues), each message was delivered to exactly **one** consumer. In publish/subscribe (pub/sub), each message is delivered to **all** subscribers. The key difference is the exchange type and the queue topology.

```
                                 ┌─────────────┐   ┌──────────────┐
                                 │ Queue (sub1) │──>│ Subscriber 1 │
┌──────────┐   fanout exchange   ├─────────────┤   ├──────────────┤
│ Producer │ ─────────────────── │ Queue (sub2) │──>│ Subscriber 2 │
└──────────┘                     ├─────────────┤   ├──────────────┤
                                 │ Queue (sub3) │──>│ Subscriber 3 │
                                 └─────────────┘   └──────────────┘
```

Each subscriber gets its own dedicated queue, bound to the fanout exchange. The fanout exchange copies every incoming message to every bound queue. Every subscriber receives every message.

### fanout exchange behavior

A **fanout** exchange ignores the routing key entirely. It delivers a copy of each message to every queue bound to it, regardless of the routing key or binding key. This makes it the simplest exchange type — no routing logic, pure broadcast.

### temporary / anonymous queues

For pub/sub, each subscriber typically does not need a permanent, named queue. Instead, it declares a **temporary queue** with these properties:

- **exclusive: true** — only this connection can consume from it; deleted when the connection closes
- **auto_delete: true** — deleted when the last consumer disconnects (redundant with exclusive, but explicit)
- **server-generated name** — pass an empty string (`""`) as the queue name, and the broker assigns a unique name like `amq.gen-JzTY20BRgKO-HjmUJj0wLg`

This way, when a subscriber disconnects, its queue (and any undelivered messages) are automatically cleaned up. No stale queues accumulate.

### named vs temporary queues for pub/sub

| approach | pros | cons |
|----------|------|------|
| temporary (exclusive) | zero cleanup, no stale queues, simple | messages published while subscriber is offline are lost |
| named durable | messages persist while subscriber is offline | requires manual cleanup, queues grow unbounded if subscriber is down |

Choose temporary queues when subscribers must only receive messages while they are online (live dashboards, log tailing). Choose named durable queues when subscribers need to catch up on missed messages (offline-capable event processing).

## getting started

### set up the fanout exchange

```bash
# declare a fanout exchange
curl -s -u guest:guest -X PUT http://localhost:15672/api/exchanges/%2f/events \
  -H "content-type: application/json" \
  -d '{"type":"fanout","durable":true}'

# verify it exists
docker compose exec rabbitmq rabbitmqctl list_exchanges name type | grep events
```

### observe bindings in real time

Open two browser tabs:
1. [http://localhost:15672/#/exchanges/%2F/events](http://localhost:15672/#/exchanges/%2F/events) — watch bindings appear as subscribers connect.
2. [http://localhost:15672/#/queues](http://localhost:15672/#/queues) — watch temporary queues appear and disappear.

## live coding

### elixir

**Publisher** (Terminal 1):

```bash
cd elixir/rabbitmq-katas
iex -S mix
```

```elixir
{:ok, conn} = AMQP.Connection.open("amqp://guest:guest@localhost:5672")
{:ok, chan} = AMQP.Channel.open(conn)

# declare the fanout exchange
:ok = AMQP.Exchange.declare(chan, "events", :fanout, durable: true)

# publish events in a loop
for i <- 1..10 do
  body = "event-#{i}: user.action at #{DateTime.utc_now()}"
  # routing key is ignored by fanout — we pass "" but it could be anything
  AMQP.Basic.publish(chan, "events", "", body)
  IO.puts("Published: #{body}")
  :timer.sleep(1000)
end

AMQP.Channel.close(chan)
AMQP.Connection.close(conn)
```

**Subscriber** (Terminal 2 — start this before or during the publisher):

```elixir
{:ok, conn} = AMQP.Connection.open("amqp://guest:guest@localhost:5672")
{:ok, chan} = AMQP.Channel.open(conn)

# declare the exchange (idempotent)
:ok = AMQP.Exchange.declare(chan, "events", :fanout, durable: true)

# declare a temporary, exclusive queue — server picks the name
{:ok, %{queue: queue_name}} = AMQP.Queue.declare(chan, "", exclusive: true)
IO.puts("Subscriber queue: #{queue_name}")

# bind it to the fanout exchange
:ok = AMQP.Queue.bind(chan, queue_name, "events")

# consume
{:ok, _tag} = AMQP.Basic.consume(chan, queue_name, nil, no_ack: true)

defmodule Subscriber do
  def loop do
    receive do
      {:basic_deliver, payload, _meta} ->
        IO.puts("[subscriber] #{payload}")
        loop()
      {:basic_consume_ok, _} ->
        IO.puts("[subscriber] Registered, waiting for events...")
        loop()
    end
  end
end

Subscriber.loop()
```

Start a **third terminal** with identical subscriber code. Both subscribers receive every event.

### node.js

**publisher.js:**

```javascript
const amqplib = require("amqplib");

async function publish() {
  const conn = await amqplib.connect("amqp://guest:guest@localhost:5672");
  const ch = await conn.createChannel();

  await ch.assertExchange("events", "fanout", { durable: true });

  let i = 0;
  const interval = setInterval(() => {
    i++;
    if (i > 10) {
      clearInterval(interval);
      setTimeout(() => conn.close(), 500);
      return;
    }
    const body = `event-${i}: user.action at ${new Date().toISOString()}`;
    // routing key is ignored — pass empty string
    ch.publish("events", "", Buffer.from(body));
    console.log(`Published: ${body}`);
  }, 1000);
}

publish();
```

**subscriber.js** (run in two separate terminals):

```javascript
const amqplib = require("amqplib");

async function subscribe() {
  const conn = await amqplib.connect("amqp://guest:guest@localhost:5672");
  const ch = await conn.createChannel();

  await ch.assertExchange("events", "fanout", { durable: true });

  // declare a temporary, exclusive queue
  const q = await ch.assertQueue("", { exclusive: true });
  console.log(`Subscriber queue: ${q.queue}`);

  // bind to the fanout exchange
  await ch.bindQueue(q.queue, "events", "");

  console.log("[subscriber] Waiting for events...");

  ch.consume(
    q.queue,
    (msg) => {
      if (msg) {
        console.log(`[subscriber] ${msg.content.toString()}`);
      }
    },
    { noAck: true }
  );
}

subscribe();
```

### python

**publisher.py:**

```python
import pika
import time
from datetime import datetime, timezone

connection = pika.BlockingConnection(
    pika.ConnectionParameters(host="localhost", port=5672,
                              credentials=pika.PlainCredentials("guest", "guest"))
)
channel = connection.channel()

channel.exchange_declare(exchange="events", exchange_type="fanout", durable=True)

for i in range(1, 11):
    body = f"event-{i}: user.action at {datetime.now(timezone.utc).isoformat()}"
    # routing key is ignored — pass empty string
    channel.basic_publish(exchange="events", routing_key="", body=body)
    print(f"Published: {body}")
    time.sleep(1)

connection.close()
```

**subscriber.py** (run in two separate terminals):

```python
import pika

connection = pika.BlockingConnection(
    pika.ConnectionParameters(host="localhost", port=5672,
                              credentials=pika.PlainCredentials("guest", "guest"))
)
channel = connection.channel()

channel.exchange_declare(exchange="events", exchange_type="fanout", durable=True)

# declare a temporary, exclusive queue
result = channel.queue_declare(queue="", exclusive=True)
queue_name = result.method.queue
print(f"Subscriber queue: {queue_name}")

# bind to the fanout exchange
channel.queue_bind(queue=queue_name, exchange="events")

def on_message(ch, method, properties, body):
    print(f"[subscriber] {body.decode()}")

channel.basic_consume(queue=queue_name, on_message_callback=on_message, auto_ack=True)
print("[subscriber] Waiting for events...")
channel.start_consuming()
```

## validation

While the publisher and subscribers are running:

```bash
# verify the exchange and bindings
docker compose exec rabbitmq rabbitmqctl list_exchanges name type | grep events
# events  fanout

docker compose exec rabbitmq rabbitmqctl list_bindings source_name destination_name routing_key
# events  amq.gen-abc123   (empty routing key)
# events  amq.gen-xyz789   (empty routing key)

# verify each subscriber queue has a consumer
docker compose exec rabbitmq rabbitmqctl list_queues name messages consumers
# amq.gen-abc123  0  1
# amq.gen-xyz789  0  1

# management API — list bindings for the exchange
curl -s -u guest:guest \
  http://localhost:15672/api/exchanges/%2f/events/bindings/source \
  | python3 -m json.tool
# should show one binding per subscriber
```

After all subscribers disconnect:

```bash
# the exclusive queues should be gone
docker compose exec rabbitmq rabbitmqctl list_queues name messages consumers
# no amq.gen-* queues listed
```

### verify broadcast behavior

1. Start 3 subscribers.
2. Publish 5 messages.
3. Each subscriber should print all 5 messages (total: 15 message deliveries for 5 published messages).

## failure modes and tradeoffs

| failure | symptom | mitigation |
|---------|---------|------------|
| no queues bound to fanout exchange | messages silently dropped — no error, no trace | ensure subscribers start before (or simultaneously with) the publisher; or use durable named queues |
| subscriber disconnects temporarily | misses all messages published while offline | use named durable queues if offline catch-up is required |
| exclusive queue on reconnect | old queue is deleted; new connection gets a new queue name | expected behavior — the subscriber restarts with a fresh queue and misses messages published during downtime |
| too many subscribers with heavy messages | broker memory pressure — each message is copied N times | monitor with `rabbitmqctl list_queues name memory`; consider topic exchange to reduce copies |
| publisher publishes with a routing key | no effect on fanout — messages still go to all queues | not a failure, but a source of confusion; document that the routing key is ignored |

> **Tip**: A fanout exchange ignores the routing key entirely. You can pass any string (or an empty string) as the routing key when publishing — it makes no difference. This is by design: fanout is pure broadcast.

> **Caution**: If no queue is bound to a fanout exchange, messages published to it are silently dropped. There is no error, no return, no dead-letter. The messages simply vanish. If you need a safety net, configure an `alternate-exchange` on the fanout exchange (see exercise 13).

> **Note**: Temporary exclusive queues are ideal for pub/sub because they self-clean. But they mean the subscriber will miss messages published while it is offline. If your use case requires durability (e.g., event sourcing, audit logs), use named durable queues with explicit bindings — and accept the responsibility of monitoring queue growth.

## stretch goal

1. **Mixed subscribers**: start one subscriber using a temporary queue and another using a named durable queue (`"events-audit"`). Disconnect both. Publish 5 messages. Reconnect both. The temporary subscriber should receive 0 messages (queue was deleted). The durable subscriber should receive all 5 (queue persisted).

```bash
# verify the named queue still has messages
docker compose exec rabbitmq rabbitmqctl list_queues name messages | grep events-audit
```

2. **Measure fan-out cost**: publish a 1 KB message to a fanout exchange with 10 bound queues. Check memory usage:

```bash
# per-queue memory
docker compose exec rabbitmq rabbitmqctl list_queues name memory messages
# the message is stored once per queue — 10x storage cost
```

3. **Add a third subscriber in a different language**: if you coded your publisher in Python, add subscribers in Elixir and Node.js. Verify that all three languages receive every message — AMQP is the lingua franca.
