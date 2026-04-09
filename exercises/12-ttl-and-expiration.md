# 12 — TTL and expiration

[Previous: 11 — dead letter exchanges](11-dead-letter-exchanges.md) | [Next: 13 — alternate exchanges](13-alternate-exchanges.md)

## objective

Control how long messages live in queues and how long idle queues survive by configuring per-message TTL, per-queue TTL, and queue expiry — understanding the subtle behavioral differences between each approach.

## technical explanation

RabbitMQ provides three time-based controls over the lifecycle of messages and queues:

### per-message TTL

Set the `expiration` property on individual messages. The value is a **string** representing milliseconds.

```
expiration: "10000"  →  message expires after 10 seconds
```

**Important behavior:** per-message TTL uses **lazy expiration**. RabbitMQ only checks expiration when a message reaches the **head of the queue**. If a message with a 5-second TTL is behind a message with a 60-second TTL, the short-lived message will not be removed until the long-lived message ahead of it is consumed or expires.

### per-queue TTL

Set the `x-message-ttl` argument when declaring a queue. All messages in the queue share the same TTL.

```
x-message-ttl: 30000  →  all messages expire after 30 seconds
```

Per-queue TTL is more predictable. Since all messages share the same TTL and are enqueued in order, messages at the head are always the oldest and expire first. RabbitMQ removes them promptly.

### interaction: which TTL wins?

When both per-message and per-queue TTL are set, the **lower value wins**. If a queue has `x-message-ttl: 30000` and a message has `expiration: "5000"`, the message expires after 5 seconds.

### queue expiry

Set the `x-expires` argument to automatically delete a queue after it has been **unused** (no consumers and no new basic.get calls) for the specified period in milliseconds.

```
x-expires: 600000  →  queue is deleted after 10 minutes of inactivity
```

This is useful for temporary reply queues, per-session queues, and other short-lived queues that should clean up after themselves.

> **Caution:** per-message TTL only removes expired messages from the head of the queue. Messages deeper in the queue may live well past their expiration time. This is called "lazy expiration" and is the most common source of confusion with TTLs.

> **Tip:** per-queue TTL (`x-message-ttl`) is more predictable for production use. Because all messages share the same deadline and are ordered by arrival, expired messages are removed promptly from the head.

> **Note:** expired messages still count toward queue length limits (`x-max-length`, `x-max-length-bytes`). They occupy space until they reach the head of the queue and are discarded or dead-lettered.

### TTL and dead-letter exchanges

When a message expires (either per-message or per-queue TTL), and the queue has a `x-dead-letter-exchange` configured, the expired message is dead-lettered with `reason: expired`. This is the foundation of the retry pattern from the previous exercise.

## getting started

### rabbitmqctl

```bash
# list queues with their TTL arguments
docker compose exec rabbitmq rabbitmqctl list_queues name arguments messages --formatter pretty_table

# set a TTL policy on all queues matching a pattern
docker compose exec rabbitmq rabbitmqctl set_policy ttl-30s "^ttl-test-" \
  '{"message-ttl": 30000}' --apply-to queues

# list policies
docker compose exec rabbitmq rabbitmqctl list_policies --formatter pretty_table
```

### management API

```bash
# create a queue with per-queue TTL of 10 seconds
curl -u guest:guest -X PUT http://localhost:15672/api/queues/%2f/ttl-queue \
  -H "content-type: application/json" \
  -d '{"durable": true, "arguments": {"x-message-ttl": 10000}}'

# create a queue with queue expiry (auto-delete after 60 seconds idle)
curl -u guest:guest -X PUT http://localhost:15672/api/queues/%2f/ephemeral-queue \
  -H "content-type: application/json" \
  -d '{"durable": false, "arguments": {"x-expires": 60000}}'

# check queue details
curl -s -u guest:guest http://localhost:15672/api/queues/%2f/ttl-queue | python3 -m json.tool

# publish a message and watch it expire
curl -u guest:guest -X POST http://localhost:15672/api/exchanges/%2f/amq.default/publish \
  -H "content-type: application/json" \
  -d '{
    "properties": {"expiration": "5000"},
    "routing_key": "ttl-queue",
    "payload": "this message will expire in 5 seconds",
    "payload_encoding": "string"
  }'

# check queue message count repeatedly
watch -n 1 'curl -s -u guest:guest http://localhost:15672/api/queues/%2f/ttl-queue \
  | python3 -c "import sys,json; q=json.load(sys.stdin); print(f\"messages: {q[\\\"messages\\\"]}\")"'
```

### management UI

1. Open http://localhost:15672 and go to the **Queues** tab.
2. Click **Add a new queue**. Set `x-message-ttl` to `10000` and observe the argument under **Arguments**.
3. Publish a few messages via the management UI and watch the message count drop to zero after 10 seconds.

## live coding

### elixir (amqp library)

```bash
cd elixir/rabbitmq-katas
iex -S mix
```

```elixir
# ── setup ──
{:ok, conn} = AMQP.Connection.open("amqp://guest:guest@localhost:5672")
{:ok, chan} = AMQP.Channel.open(conn)

# ── per-queue TTL ──
AMQP.Queue.declare(chan, "ttl-queue-10s", durable: true,
  arguments: [{"x-message-ttl", :signedint, 10_000}]
)

# publish 3 messages
for i <- 1..3 do
  AMQP.Basic.publish(chan, "", "ttl-queue-10s", "message-#{i}")
end
IO.puts("published 3 messages — they will expire in 10 seconds")

# check immediately
{:ok, %{message_count: count}} = AMQP.Queue.status(chan, "ttl-queue-10s")
IO.puts("messages now: #{count}")

# wait 12 seconds and check again
Process.sleep(12_000)
{:ok, %{message_count: count}} = AMQP.Queue.status(chan, "ttl-queue-10s")
IO.puts("messages after 12s: #{count}")  # should be 0

# ── per-message TTL ──
AMQP.Queue.declare(chan, "mixed-ttl-queue", durable: true)

# publish messages with different TTLs
AMQP.Basic.publish(chan, "", "mixed-ttl-queue", "short-lived", expiration: "3000")
AMQP.Basic.publish(chan, "", "mixed-ttl-queue", "long-lived", expiration: "60000")
AMQP.Basic.publish(chan, "", "mixed-ttl-queue", "also-short", expiration: "3000")
IO.puts("published 3 messages with mixed TTLs")

# wait 5 seconds
Process.sleep(5_000)

# consume what remains — the "also-short" message may still be present
# because it is behind "long-lived" (lazy expiration!)
defmodule TTLDrain do
  def drain(chan, queue) do
    case AMQP.Basic.get(chan, queue, no_ack: true) do
      {:ok, body, _meta} ->
        IO.puts("  still in queue: #{body}")
        drain(chan, queue)
      {:empty, _} ->
        IO.puts("  queue is now empty")
    end
  end
end

IO.puts("remaining messages after 5s:")
TTLDrain.drain(chan, "mixed-ttl-queue")

# ── per-message TTL vs per-queue TTL ──
AMQP.Queue.declare(chan, "both-ttl-queue", durable: true,
  arguments: [{"x-message-ttl", :signedint, 30_000}]  # 30 second queue TTL
)

# publish a message with a shorter per-message TTL
AMQP.Basic.publish(chan, "", "both-ttl-queue", "short-wins", expiration: "5000")
IO.puts("published with per-message TTL 5s, per-queue TTL 30s — lower wins")

Process.sleep(7_000)
{:ok, %{message_count: count}} = AMQP.Queue.status(chan, "both-ttl-queue")
IO.puts("messages after 7s: #{count}")  # should be 0 (5s TTL won)

# ── queue expiry ──
AMQP.Queue.declare(chan, "expiring-queue", durable: false,
  arguments: [{"x-expires", :signedint, 15_000}]  # 15 seconds
)
IO.puts("created expiring-queue — will auto-delete after 15s idle")

Process.sleep(17_000)
try do
  AMQP.Queue.status(chan, "expiring-queue")
rescue
  _ -> IO.puts("expiring-queue no longer exists (auto-deleted)")
end

# ── cleanup ──
AMQP.Channel.close(chan)
AMQP.Connection.close(conn)
```

### node.js (amqplib)

```bash
cd nodejs/rabbitmq-katas
npx tsx src/main.ts
```

```typescript
import amqplib from "amqplib";

async function main() {
  const conn = await amqplib.connect("amqp://guest:guest@localhost:5672");
  const chan = await conn.createChannel();

  // ── per-queue TTL ──
  await chan.assertQueue("ttl-queue-10s", {
    durable: true,
    arguments: { "x-message-ttl": 10000 },
  });

  for (let i = 1; i <= 3; i++) {
    chan.sendToQueue("ttl-queue-10s", Buffer.from(`message-${i}`));
  }
  console.log("published 3 messages — they will expire in 10 seconds");

  let info = await chan.checkQueue("ttl-queue-10s");
  console.log(`messages now: ${info.messageCount}`);

  await new Promise((r) => setTimeout(r, 12000));
  info = await chan.checkQueue("ttl-queue-10s");
  console.log(`messages after 12s: ${info.messageCount}`); // should be 0

  // ── per-message TTL ──
  await chan.assertQueue("mixed-ttl-queue", { durable: true });

  chan.sendToQueue("mixed-ttl-queue", Buffer.from("short-lived"), {
    expiration: "3000",
  });
  chan.sendToQueue("mixed-ttl-queue", Buffer.from("long-lived"), {
    expiration: "60000",
  });
  chan.sendToQueue("mixed-ttl-queue", Buffer.from("also-short"), {
    expiration: "3000",
  });
  console.log("published 3 messages with mixed TTLs");

  await new Promise((r) => setTimeout(r, 5000));

  // drain remaining messages
  console.log("remaining messages after 5s:");
  let msg;
  while ((msg = await chan.get("mixed-ttl-queue", { noAck: true }))) {
    console.log(`  still in queue: ${msg.content.toString()}`);
  }
  console.log("  queue is now empty");

  // ── per-message TTL vs per-queue TTL ──
  await chan.assertQueue("both-ttl-queue", {
    durable: true,
    arguments: { "x-message-ttl": 30000 },
  });

  chan.sendToQueue("both-ttl-queue", Buffer.from("short-wins"), {
    expiration: "5000",
  });
  console.log("published with per-message TTL 5s, per-queue TTL 30s");

  await new Promise((r) => setTimeout(r, 7000));
  info = await chan.checkQueue("both-ttl-queue");
  console.log(`messages after 7s: ${info.messageCount}`); // should be 0

  // ── queue expiry ──
  await chan.assertQueue("expiring-queue", {
    durable: false,
    arguments: { "x-expires": 15000 },
  });
  console.log("created expiring-queue — will auto-delete after 15s idle");

  await new Promise((r) => setTimeout(r, 17000));
  try {
    await chan.checkQueue("expiring-queue");
    console.log("expiring-queue still exists (unexpected)");
  } catch {
    console.log("expiring-queue no longer exists (auto-deleted)");
    // channel is now closed due to the error — need to reopen
  }

  await conn.close();
}

main().catch(console.error);
```

### python (pika)

```bash
cd python/rabbitmq-katas
source .venv/bin/activate
python3 src/main.py
```

```python
import pika
import time

conn = pika.BlockingConnection(
    pika.ConnectionParameters("localhost", 5672, "/",
        pika.PlainCredentials("guest", "guest"))
)
chan = conn.channel()

# ── per-queue TTL ──
chan.queue_declare(
    queue="ttl-queue-10s",
    durable=True,
    arguments={"x-message-ttl": 10000},
)

for i in range(1, 4):
    chan.basic_publish(exchange="", routing_key="ttl-queue-10s", body=f"message-{i}")
print("published 3 messages — they will expire in 10 seconds")

res = chan.queue_declare(queue="ttl-queue-10s", passive=True)
print(f"messages now: {res.method.message_count}")

time.sleep(12)
res = chan.queue_declare(queue="ttl-queue-10s", passive=True)
print(f"messages after 12s: {res.method.message_count}")  # should be 0

# ── per-message TTL ──
chan.queue_declare(queue="mixed-ttl-queue", durable=True)

chan.basic_publish(exchange="", routing_key="mixed-ttl-queue", body="short-lived",
    properties=pika.BasicProperties(expiration="3000"))
chan.basic_publish(exchange="", routing_key="mixed-ttl-queue", body="long-lived",
    properties=pika.BasicProperties(expiration="60000"))
chan.basic_publish(exchange="", routing_key="mixed-ttl-queue", body="also-short",
    properties=pika.BasicProperties(expiration="3000"))
print("published 3 messages with mixed TTLs")

time.sleep(5)

print("remaining messages after 5s:")
while True:
    method, properties, body = chan.basic_get(queue="mixed-ttl-queue", auto_ack=True)
    if method is None:
        print("  queue is now empty")
        break
    print(f"  still in queue: {body.decode()}")

# ── per-message TTL vs per-queue TTL ──
chan.queue_declare(
    queue="both-ttl-queue",
    durable=True,
    arguments={"x-message-ttl": 30000},
)

chan.basic_publish(exchange="", routing_key="both-ttl-queue", body="short-wins",
    properties=pika.BasicProperties(expiration="5000"))
print("published with per-message TTL 5s, per-queue TTL 30s — lower wins")

time.sleep(7)
res = chan.queue_declare(queue="both-ttl-queue", passive=True)
print(f"messages after 7s: {res.method.message_count}")  # should be 0

# ── queue expiry ──
chan.queue_declare(
    queue="expiring-queue",
    durable=False,
    arguments={"x-expires": 15000},
)
print("created expiring-queue — will auto-delete after 15s idle")

time.sleep(17)
try:
    chan.queue_declare(queue="expiring-queue", passive=True)
    print("expiring-queue still exists (unexpected)")
except pika.exceptions.ChannelClosedByBroker:
    print("expiring-queue no longer exists (auto-deleted)")
    # channel was closed by the 404 — reopen if needed
    chan = conn.channel()

conn.close()
```

## validation

1. **Per-queue TTL works.** Publish messages to `ttl-queue-10s` and verify the queue is empty after 10 seconds.

2. **Per-message TTL lazy expiration.** Publish messages with mixed TTLs and verify that short-TTL messages behind long-TTL messages are **not** removed until the long-TTL message at the head is consumed or expires.

3. **Lower TTL wins.** Publish a message with `expiration: "5000"` to a queue with `x-message-ttl: 30000` and confirm it expires after 5 seconds, not 30.

4. **Queue expiry works.** Create a queue with `x-expires: 15000`, do not consume from it, and verify it disappears after 15 seconds.

```bash
# monitor message counts in real time
watch -n 1 'curl -s -u guest:guest http://localhost:15672/api/queues/%2f \
  | python3 -c "
import sys, json
for q in json.load(sys.stdin):
    if \"ttl\" in q[\"name\"] or \"expir\" in q[\"name\"] or \"both\" in q[\"name\"]:
        print(f\"{q[\"name\"]}: {q[\"messages\"]} messages\")
"'
```

## failure modes and tradeoffs

| failure mode | consequence | mitigation |
|-------------|-------------|------------|
| per-message TTL with mixed expirations | short-lived messages stuck behind long-lived ones are not removed on time | use per-queue TTL for uniform expiration, or use separate queues for different TTL tiers |
| expired messages counting toward max-length | queue reaches max-length limit even though messages are technically expired | combine TTL with DLX to actively remove expired messages; avoid relying on per-message TTL with max-length |
| very short x-expires on a queue | queue is deleted while a consumer is temporarily disconnected | use reasonable idle timeouts (minutes, not seconds) and handle `NOT_FOUND` errors gracefully |
| TTL = 0 | message is discarded immediately unless it can be delivered to a consumer right now | only use TTL 0 for "deliver or drop" semantics intentionally |
| changing x-message-ttl on an existing queue | `PRECONDITION_FAILED` — queue arguments are immutable | delete and recreate the queue, or use policies which can be updated at runtime |

> **Tip:** use **policies** to manage TTL in production. Policies can be changed without recreating queues:
> ```bash
> docker compose exec rabbitmq rabbitmqctl set_policy message-ttl "^ttl-" \
>   '{"message-ttl": 60000}' --apply-to queues
> ```

## stretch goal

Build a "delayed message" system using TTL and DLX:

1. Create a set of delay queues: `delay-1s`, `delay-5s`, `delay-30s` (each with the corresponding `x-message-ttl` and DLX pointing to a `delivery-exchange`).
2. Write a publisher that accepts a delay parameter and routes the message to the appropriate delay queue.
3. Bind a `delivery-queue` to `delivery-exchange` and consume from it.
4. Verify that messages arrive at the consumer after the specified delay (within a 1-second tolerance).

This is the foundation for delayed/scheduled message delivery without the RabbitMQ delayed message exchange plugin.
