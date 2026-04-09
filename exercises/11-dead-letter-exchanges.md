# 11 — dead letter exchanges

[Previous: 10 — acknowledgments and confirms](10-acknowledgments-and-confirms.md) | [Next: 12 — TTL and expiration](12-ttl-and-expiration.md)

## objective

Configure dead letter exchanges (DLX) so that messages that cannot be processed — rejected, expired, or dropped due to overflow — are automatically routed to a secondary exchange for inspection, retry, or archival instead of being silently discarded.

## technical explanation

A dead letter exchange is a normal exchange that receives messages which have been "dead-lettered" from another queue. You configure it by declaring a queue with the `x-dead-letter-exchange` argument. When a message in that queue meets one of the dead-lettering conditions, RabbitMQ removes it from the original queue and publishes it to the designated DLX.

### when messages are dead-lettered

| condition | trigger |
|-----------|---------|
| **rejected or nacked** | consumer calls `basic.reject` or `basic.nack` with `requeue=false` |
| **TTL expired** | per-message `expiration` or per-queue `x-message-ttl` elapsed |
| **queue overflow** | queue length exceeds `x-max-length` or `x-max-length-bytes` and `overflow` is `reject-publish` or `drop-head` (default) |

### key arguments

| argument | purpose |
|----------|---------|
| `x-dead-letter-exchange` | the exchange to publish dead-lettered messages to |
| `x-dead-letter-routing-key` | override the original message's routing key when dead-lettering (optional) |

If you omit `x-dead-letter-routing-key`, the message retains its original routing key.

### the x-death header

Every dead-lettered message gets an `x-death` header — an array of records, one per dead-lettering event. Each record contains:

| field | meaning |
|-------|---------|
| `queue` | the queue the message was dead-lettered from |
| `reason` | `rejected`, `expired`, or `maxlen` |
| `count` | how many times this message was dead-lettered from this queue for this reason |
| `exchange` | the exchange the message was originally published to |
| `routing-keys` | the routing keys the message had |
| `time` | timestamp of the dead-lettering event |

### retry pattern

A common production pattern uses DLX to implement retry with backoff:

```
main-queue (DLX → retry-exchange)
    ↓ (reject/nack without requeue)
retry-exchange → wait-queue (TTL = 5s, DLX → main-exchange)
    ↓ (TTL expires)
main-exchange → main-queue
```

The message bounces between the main queue and the wait queue. Each pass through the wait queue adds a delay before the retry. You track how many times a message has been retried by inspecting the `x-death` header's `count` field.

> **Caution:** without tracking retry count, you create an infinite retry loop. Always inspect the `x-death` header and route messages to a permanent dead-letter queue (parking lot) after a maximum number of attempts.

> **Note:** dead-lettered messages retain all original properties (headers, content-type, body, etc.) plus the `x-death` metadata. This means consumers of the DLX queue can inspect and even republish the original message.

## getting started

### rabbitmqctl

```bash
# declare a queue with a dead-letter exchange
docker compose exec rabbitmq rabbitmqctl eval 'rabbit_amqqueue:declare(
  rabbit_misc:r(<<"/">>, queue, <<"work-queue">>),
  true, false, [{<<"x-dead-letter-exchange">>, longstr, <<"dlx">>}],
  none, <<"guest">>).'

# list queues with their DLX arguments
docker compose exec rabbitmq rabbitmqctl list_queues name arguments --formatter pretty_table
```

### management API

```bash
# create the dead-letter exchange
curl -u guest:guest -X PUT http://localhost:15672/api/exchanges/%2f/dlx \
  -H "content-type: application/json" \
  -d '{"type": "fanout", "durable": true}'

# create a queue bound to that DLX for inspection
curl -u guest:guest -X PUT http://localhost:15672/api/queues/%2f/dead-letters \
  -H "content-type: application/json" \
  -d '{"durable": true}'

curl -u guest:guest -X POST http://localhost:15672/api/bindings/%2f/e/dlx/q/dead-letters \
  -H "content-type: application/json" \
  -d '{}'

# create the main queue with DLX configured
curl -u guest:guest -X PUT http://localhost:15672/api/queues/%2f/work-queue \
  -H "content-type: application/json" \
  -d '{"durable": true, "arguments": {"x-dead-letter-exchange": "dlx"}}'

# check queue details (look for dead_letter_exchange in arguments)
curl -s -u guest:guest http://localhost:15672/api/queues/%2f/work-queue | python3 -m json.tool

# peek at messages in the dead-letters queue
curl -u guest:guest -X POST http://localhost:15672/api/queues/%2f/dead-letters/get \
  -H "content-type: application/json" \
  -d '{"count": 5, "ackmode": "ack_requeue_true", "encoding": "auto"}'
```

### management UI

1. Open http://localhost:15672 and go to the **Exchanges** tab.
2. Look for the `dlx` exchange. Click it and verify bindings.
3. Go to **Queues** and click `work-queue`. Under **Arguments**, confirm `x-dead-letter-exchange` is set.
4. After running the exercises below, check the `dead-letters` queue to see dead-lettered messages and their `x-death` headers.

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

# declare the dead-letter exchange and its catch-all queue
AMQP.Exchange.declare(chan, "dlx", :fanout, durable: true)
AMQP.Queue.declare(chan, "dead-letters", durable: true)
AMQP.Queue.bind(chan, "dead-letters", "dlx")

# declare the main exchange and work queue with DLX
AMQP.Exchange.declare(chan, "main-exchange", :direct, durable: true)
AMQP.Queue.declare(chan, "work-queue", durable: true,
  arguments: [
    {"x-dead-letter-exchange", :longstr, "dlx"}
  ]
)
AMQP.Queue.bind(chan, "work-queue", "main-exchange", routing_key: "work")

# ── publish some messages ──
for i <- 1..5 do
  AMQP.Basic.publish(chan, "main-exchange", "work", "task-#{i}",
    persistent: true,
    content_type: "text/plain"
  )
end
IO.puts("published 5 messages to work-queue")

# ── consume and reject every other message ──
{:ok, _consumer_tag} = AMQP.Basic.consume(chan, "work-queue", nil, no_ack: false)

defmodule DLXConsumer do
  def handle_messages(chan, count \\ 0) do
    receive do
      {:basic_deliver, payload, %{delivery_tag: tag}} ->
        IO.puts("received: #{payload}")
        if rem(count, 2) == 0 do
          IO.puts("  -> acking")
          AMQP.Basic.ack(chan, tag)
        else
          IO.puts("  -> rejecting (will dead-letter)")
          AMQP.Basic.reject(chan, tag, requeue: false)
        end
        handle_messages(chan, count + 1)

      {:basic_consume_ok, _} ->
        handle_messages(chan, count)
    after
      3_000 ->
        IO.puts("no more messages")
    end
  end
end

DLXConsumer.handle_messages(chan)

# ── inspect the dead-letter queue ──
{:ok, msg, %{headers: headers}} = AMQP.Basic.get(chan, "dead-letters", no_ack: false)
IO.puts("dead-lettered message: #{msg}")
IO.inspect(headers, label: "headers (look for x-death)")

# ── cleanup ──
AMQP.Channel.close(chan)
AMQP.Connection.close(conn)
```

#### retry pattern with backoff

```elixir
{:ok, conn} = AMQP.Connection.open("amqp://guest:guest@localhost:5672")
{:ok, chan} = AMQP.Channel.open(conn)

# retry exchange
AMQP.Exchange.declare(chan, "retry-exchange", :direct, durable: true)

# wait queue: messages sit here for 5 seconds, then dead-letter back to main
AMQP.Queue.declare(chan, "wait-queue", durable: true,
  arguments: [
    {"x-dead-letter-exchange", :longstr, "main-exchange"},
    {"x-message-ttl", :signedint, 5_000}
  ]
)
AMQP.Queue.bind(chan, "wait-queue", "retry-exchange", routing_key: "work")

# update work-queue DLX to point at retry-exchange
AMQP.Queue.delete(chan, "work-queue")
AMQP.Queue.declare(chan, "work-queue", durable: true,
  arguments: [
    {"x-dead-letter-exchange", :longstr, "retry-exchange"}
  ]
)
AMQP.Queue.bind(chan, "work-queue", "main-exchange", routing_key: "work")

# publish a message
AMQP.Basic.publish(chan, "main-exchange", "work", "retry-me", persistent: true)

# consume and always reject (up to 3 times)
max_retries = 3

defmodule RetryConsumer do
  def run(chan, max_retries) do
    {:ok, _} = AMQP.Basic.consume(chan, "work-queue", nil, no_ack: false)
    loop(chan, max_retries)
  end

  defp loop(chan, max_retries) do
    receive do
      {:basic_deliver, payload, %{delivery_tag: tag, headers: headers}} ->
        retry_count = get_retry_count(headers, "work-queue")
        IO.puts("received: #{payload}, retry count: #{retry_count}")

        if retry_count >= max_retries do
          IO.puts("  -> max retries reached, acking (send to parking lot in production)")
          AMQP.Basic.ack(chan, tag)
        else
          IO.puts("  -> rejecting, will retry after wait-queue TTL")
          AMQP.Basic.reject(chan, tag, requeue: false)
        end
        loop(chan, max_retries)

      {:basic_consume_ok, _} ->
        loop(chan, max_retries)
    after
      20_000 ->
        IO.puts("done — waited 20 seconds")
    end
  end

  defp get_retry_count(nil, _queue_name), do: 0
  defp get_retry_count(headers, queue_name) do
    case List.keyfind(headers, "x-death", 0) do
      {"x-death", :array, deaths} ->
        Enum.reduce(deaths, 0, fn {:table, fields}, acc ->
          case {List.keyfind(fields, "queue", 0), List.keyfind(fields, "count", 0)} do
            {{"queue", :longstr, ^queue_name}, {"count", :signedint, count}} -> acc + count
            _ -> acc
          end
        end)
      _ -> 0
    end
  end
end

RetryConsumer.run(chan, max_retries)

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

  // declare the dead-letter exchange and catch-all queue
  await chan.assertExchange("dlx", "fanout", { durable: true });
  await chan.assertQueue("dead-letters", { durable: true });
  await chan.bindQueue("dead-letters", "dlx", "");

  // declare the main exchange and work queue with DLX
  await chan.assertExchange("main-exchange", "direct", { durable: true });
  await chan.assertQueue("work-queue", {
    durable: true,
    arguments: {
      "x-dead-letter-exchange": "dlx",
    },
  });
  await chan.bindQueue("work-queue", "main-exchange", "work");

  // publish some messages
  for (let i = 1; i <= 5; i++) {
    chan.publish("main-exchange", "work", Buffer.from(`task-${i}`), {
      persistent: true,
      contentType: "text/plain",
    });
  }
  console.log("published 5 messages to work-queue");

  // consume and reject every other message
  let count = 0;
  await chan.consume(
    "work-queue",
    (msg) => {
      if (!msg) return;
      const body = msg.content.toString();
      console.log(`received: ${body}`);

      if (count % 2 === 0) {
        console.log("  -> acking");
        chan.ack(msg);
      } else {
        console.log("  -> rejecting (will dead-letter)");
        chan.reject(msg, false); // requeue = false
      }
      count++;
    },
    { noAck: false }
  );

  // wait a moment, then inspect the dead-letter queue
  await new Promise((resolve) => setTimeout(resolve, 2000));
  const dlMsg = await chan.get("dead-letters", { noAck: false });
  if (dlMsg) {
    console.log(`dead-lettered message: ${dlMsg.content.toString()}`);
    console.log("headers:", JSON.stringify(dlMsg.properties.headers, null, 2));
    // look for x-death array in headers
    chan.ack(dlMsg);
  }

  await chan.close();
  await conn.close();
}

main().catch(console.error);
```

#### retry pattern with backoff

```typescript
import amqplib from "amqplib";

async function retryDemo() {
  const conn = await amqplib.connect("amqp://guest:guest@localhost:5672");
  const chan = await conn.createChannel();
  const MAX_RETRIES = 3;

  // main exchange
  await chan.assertExchange("main-exchange", "direct", { durable: true });

  // retry exchange
  await chan.assertExchange("retry-exchange", "direct", { durable: true });

  // wait queue: TTL 5s, then dead-letter back to main
  await chan.assertQueue("wait-queue", {
    durable: true,
    arguments: {
      "x-dead-letter-exchange": "main-exchange",
      "x-message-ttl": 5000,
    },
  });
  await chan.bindQueue("wait-queue", "retry-exchange", "work");

  // work queue: DLX goes to retry-exchange
  await chan.deleteQueue("work-queue").catch(() => {});
  await chan.assertQueue("work-queue", {
    durable: true,
    arguments: {
      "x-dead-letter-exchange": "retry-exchange",
    },
  });
  await chan.bindQueue("work-queue", "main-exchange", "work");

  // publish
  chan.publish("main-exchange", "work", Buffer.from("retry-me"), {
    persistent: true,
  });

  // consume with retry tracking
  await chan.consume(
    "work-queue",
    (msg) => {
      if (!msg) return;
      const body = msg.content.toString();
      const xDeath = msg.properties.headers?.["x-death"] ?? [];

      // sum up the count for this queue
      const retryCount = xDeath
        .filter((d: any) => d.queue === "work-queue")
        .reduce((sum: number, d: any) => sum + (d.count ?? 0), 0);

      console.log(`received: ${body}, retry count: ${retryCount}`);

      if (retryCount >= MAX_RETRIES) {
        console.log("  -> max retries reached, acking");
        chan.ack(msg);
      } else {
        console.log("  -> rejecting, will retry after 5s");
        chan.reject(msg, false);
      }
    },
    { noAck: false }
  );

  // let retries play out
  setTimeout(async () => {
    console.log("shutting down");
    await chan.close();
    await conn.close();
  }, 25000);
}

retryDemo().catch(console.error);
```

### python (pika)

```bash
cd python/rabbitmq-katas
source .venv/bin/activate
python3 src/main.py
```

```python
import pika
import json

conn = pika.BlockingConnection(
    pika.ConnectionParameters("localhost", 5672, "/",
        pika.PlainCredentials("guest", "guest"))
)
chan = conn.channel()

# declare the dead-letter exchange and catch-all queue
chan.exchange_declare(exchange="dlx", exchange_type="fanout", durable=True)
chan.queue_declare(queue="dead-letters", durable=True)
chan.queue_bind(queue="dead-letters", exchange="dlx")

# declare the main exchange and work queue with DLX
chan.exchange_declare(exchange="main-exchange", exchange_type="direct", durable=True)
chan.queue_declare(
    queue="work-queue",
    durable=True,
    arguments={
        "x-dead-letter-exchange": "dlx",
    },
)
chan.queue_bind(queue="work-queue", exchange="main-exchange", routing_key="work")

# publish some messages
for i in range(1, 6):
    chan.basic_publish(
        exchange="main-exchange",
        routing_key="work",
        body=f"task-{i}",
        properties=pika.BasicProperties(
            delivery_mode=2,  # persistent
            content_type="text/plain",
        ),
    )
print("published 5 messages to work-queue")

# consume and reject every other message
count = 0

def on_message(ch, method, properties, body):
    global count
    print(f"received: {body.decode()}")
    if count % 2 == 0:
        print("  -> acking")
        ch.basic_ack(delivery_tag=method.delivery_tag)
    else:
        print("  -> rejecting (will dead-letter)")
        ch.basic_reject(delivery_tag=method.delivery_tag, requeue=False)
    count += 1
    if count >= 5:
        ch.stop_consuming()

chan.basic_consume(queue="work-queue", on_message_callback=on_message, auto_ack=False)
chan.start_consuming()

# inspect the dead-letter queue
method, properties, body = chan.basic_get(queue="dead-letters", auto_ack=False)
if method:
    print(f"dead-lettered message: {body.decode()}")
    print(f"headers: {properties.headers}")
    # look for x-death in properties.headers
    chan.basic_ack(delivery_tag=method.delivery_tag)

conn.close()
```

#### retry pattern with backoff

```python
import pika
import time

conn = pika.BlockingConnection(
    pika.ConnectionParameters("localhost", 5672, "/",
        pika.PlainCredentials("guest", "guest"))
)
chan = conn.channel()
MAX_RETRIES = 3

chan.exchange_declare(exchange="main-exchange", exchange_type="direct", durable=True)
chan.exchange_declare(exchange="retry-exchange", exchange_type="direct", durable=True)

# wait queue: messages sit here for 5s, then dead-letter back to main
chan.queue_declare(
    queue="wait-queue",
    durable=True,
    arguments={
        "x-dead-letter-exchange": "main-exchange",
        "x-message-ttl": 5000,
    },
)
chan.queue_bind(queue="wait-queue", exchange="retry-exchange", routing_key="work")

# work queue: DLX goes to retry-exchange
try:
    chan.queue_delete(queue="work-queue")
except Exception:
    pass
chan.queue_declare(
    queue="work-queue",
    durable=True,
    arguments={
        "x-dead-letter-exchange": "retry-exchange",
    },
)
chan.queue_bind(queue="work-queue", exchange="main-exchange", routing_key="work")

# publish
chan.basic_publish(exchange="main-exchange", routing_key="work", body="retry-me",
    properties=pika.BasicProperties(delivery_mode=2))

def on_message(ch, method, properties, body):
    x_death = (properties.headers or {}).get("x-death", [])
    retry_count = sum(
        d.get("count", 0) for d in x_death if d.get("queue") == "work-queue"
    )
    print(f"received: {body.decode()}, retry count: {retry_count}")

    if retry_count >= MAX_RETRIES:
        print("  -> max retries reached, acking")
        ch.basic_ack(delivery_tag=method.delivery_tag)
        ch.stop_consuming()
    else:
        print(f"  -> rejecting, will retry after wait-queue TTL")
        ch.basic_reject(delivery_tag=method.delivery_tag, requeue=False)

chan.basic_consume(queue="work-queue", on_message_callback=on_message, auto_ack=False)
print("waiting for retries (this will take ~15-20 seconds)...")
chan.start_consuming()

conn.close()
```

## validation

1. **Dead-lettered messages arrive in the DLX queue.** After rejecting messages, check the `dead-letters` queue in the management UI. The message count should match the number of rejections.

2. **x-death headers are present.** Inspect a dead-lettered message's properties. The `x-death` header should contain at least one entry with `reason: rejected`, the original queue name, and a count.

3. **Retry pattern completes.** The retry consumer should log each attempt with an increasing retry count and eventually ack the message after reaching the maximum.

```bash
# verify dead-letter queue has messages
curl -s -u guest:guest http://localhost:15672/api/queues/%2f/dead-letters \
  | python3 -c "import sys,json; q=json.load(sys.stdin); print(f'messages: {q[\"messages\"]}')"

# peek at a dead-lettered message to confirm x-death header
curl -s -u guest:guest -X POST http://localhost:15672/api/queues/%2f/dead-letters/get \
  -H "content-type: application/json" \
  -d '{"count": 1, "ackmode": "ack_requeue_true", "encoding": "auto"}' \
  | python3 -m json.tool
```

## failure modes and tradeoffs

| failure mode | consequence | mitigation |
|-------------|-------------|------------|
| DLX exchange does not exist | dead-lettered messages are silently dropped | always declare the DLX before declaring the queue that references it |
| no queue bound to DLX | messages are published to DLX but routed nowhere — lost | bind a catch-all queue to the DLX (use fanout type) |
| infinite retry loop | message bounces forever between work queue and wait queue, consuming resources | track `x-death` count and route to a parking lot queue after N retries |
| DLX routing key mismatch | messages dead-lettered to a direct/topic DLX miss the binding | use `x-dead-letter-routing-key` to set a predictable key, or use a fanout DLX |
| queue redeclare conflict | changing DLX arguments on an existing queue raises a `PRECONDITION_FAILED` error | delete and recreate the queue, or use a policy instead of queue arguments |

> **Tip:** you can also set DLX via a **policy** instead of queue arguments. Policies can be changed at runtime without recreating the queue:
> ```bash
> docker compose exec rabbitmq rabbitmqctl set_policy dlx-policy "^work-" \
>   '{"dead-letter-exchange": "dlx"}' --apply-to queues
> ```

## stretch goal

Implement an **exponential backoff retry** system using multiple wait queues with increasing TTLs:

- `wait-queue-1s` (TTL 1 second)
- `wait-queue-5s` (TTL 5 seconds)
- `wait-queue-30s` (TTL 30 seconds)

Your consumer should inspect the `x-death` count and republish to the appropriate wait queue for the current retry level. After 3 retries, route the message to a permanent `parking-lot` queue and alert (log a warning).
