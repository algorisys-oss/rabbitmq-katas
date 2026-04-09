# 18 — streams

[Previous: 17 — quorum queues](17-quorum-queues.md) | [Next: 19 — clustering and federation](19-clustering-and-federation.md)

## objective

Use RabbitMQ streams — an append-only log data structure (available since RabbitMQ 3.9) — to achieve large fan-out, message replay, and time-based or offset-based consumption. Understand when to use streams instead of queues.

## technical explanation

### what is a stream?

A stream is a persistent, replicated, append-only log. Unlike a traditional queue, messages in a stream are not removed when consumed. Multiple consumers can read the same stream independently, each tracking their own offset. This is conceptually similar to Apache Kafka topics/partitions.

Streams are declared with `x-queue-type: stream`.

### streams vs queues

| concern | classic/quorum queue | stream |
|---------|---------------------|--------|
| message lifecycle | removed on ack | retained until retention policy evicts |
| consumer model | competing consumers (round-robin) | independent consumers (each reads the full log) |
| fan-out | each consumer gets different messages | each consumer gets all messages |
| replay | not possible once acked | consumers can seek to any offset |
| ack/nack | yes — per-message acknowledgement | **no** — consumers track their own offset |
| ordering | FIFO per queue | strict append order |
| use case | work distribution, task queues | event sourcing, audit logs, fan-out, replay |

### offset tracking

When consuming a stream, you specify where to start reading using the `x-stream-offset` argument on `basic.consume`:

| offset value | meaning |
|-------------|---------|
| `first` | start from the beginning of the stream |
| `last` | start from the last chunk written to the stream |
| `next` | start from the next message published after the consumer attaches (like a live tail) |
| `timestamp` | start from the first message published at or after a given Unix timestamp (in seconds) |
| specific integer | start from a specific offset number |

The offset is a 0-based index into the stream log. Each message has an offset assigned by the broker in publish order.

### retention policies

Streams retain all messages by default. To limit storage, use retention arguments:

- `x-max-length-bytes` — maximum total size of the stream in bytes. Older segments are deleted when this limit is exceeded.
- `x-max-age` — maximum age of messages. Messages older than this are deleted. Accepts values like `1h`, `7D`, `30m`, `1Y`.

Retention is applied at the segment level, not per-message. A segment is a chunk of the log file. When the oldest segment exceeds the retention policy, the entire segment is deleted.

### the stream protocol

RabbitMQ provides two ways to access streams:

1. **AMQP 0-9-1** — use `basic.consume` with `x-stream-offset`. This works with existing client libraries (amqplib, pika, amqp). It has higher overhead per message because AMQP was designed for queue semantics.
2. **RabbitMQ Stream Protocol** — a dedicated binary protocol on port 5552, optimized for high-throughput streaming. Provides sub-batching, credit-based flow control, and lower overhead. Requires a stream-specific client library.

For this exercise, we use the AMQP protocol since it works with the standard libraries you already know.

### consumer prefetch for streams

When consuming streams over AMQP, you must set `basic.qos` (prefetch). The broker uses the prefetch to control how many messages it pushes to the consumer at once. Without a prefetch, the broker may push the entire stream to the consumer, overwhelming it.

> **Caution**: Streams do not support `basic.ack` or `basic.nack` in the traditional sense. When consuming via AMQP, you must set `auto_ack: false` and send acks to control flow (the ack acts as a credit mechanism, not a "message processed" signal). But the message is never removed from the stream.

> **Tip**: Streams excel at fan-out (multiple consumers reading the same data) and replay (re-reading historical messages). Queues excel at work distribution (competing consumers). If you need both, publish to a fanout or topic exchange that routes to both a stream (for audit/replay) and a queue (for workers).

> **Note**: The RabbitMQ stream protocol (`rabbitmq-stream` plugin, port 5552) is significantly faster than AMQP for stream operations. If throughput matters, use a dedicated stream client library. However, AMQP access is convenient for getting started and works with existing code.

## getting started

### 1. verify the broker is running

```bash
docker compose up -d
docker compose exec rabbitmq rabbitmqctl await_startup
```

### 2. verify the stream plugin is enabled

```bash
docker compose exec rabbitmq rabbitmq-plugins list | grep stream
# [E*] rabbitmq_stream          (should be enabled)
# [E*] rabbitmq_stream_management
```

If not enabled:

```bash
docker compose exec rabbitmq rabbitmq-plugins enable rabbitmq_stream rabbitmq_stream_management
```

### 3. declare a stream via the management API

```bash
curl -s -u guest:guest -X PUT \
  -H "content-type: application/json" \
  -d '{"durable":true,"arguments":{"x-queue-type":"stream","x-max-length-bytes":104857600,"x-max-age":"24h"}}' \
  http://localhost:15672/api/queues/%2f/events

# verify
curl -s -u guest:guest http://localhost:15672/api/queues/%2f/events | python3 -m json.tool
# look for "type": "stream"
```

### 4. publish test messages and inspect

```bash
# publish 5 messages
for i in $(seq 1 5); do
  curl -s -u guest:guest -X POST \
    -H "content-type: application/json" \
    -d "{\"properties\":{\"delivery_mode\":2},\"routing_key\":\"events\",\"payload\":\"event-$i\",\"payload_encoding\":\"string\"}" \
    http://localhost:15672/api/exchanges/%2f/amq.default/publish
done

# check stream info
docker compose exec rabbitmq rabbitmqctl list_queues name type messages
# events   stream   5
```

### 5. explore in the management UI

Open [http://localhost:15672](http://localhost:15672). Go to **Queues** > `events`. Notice:

- **Type**: stream
- **Messages**: the total count — it does not decrease as consumers read
- **Policy**: retention settings
- **Get messages**: you can read from any offset

## live coding

### elixir (amqp library)

```bash
cd elixir/rabbitmq-katas
iex -S mix
```

#### declare a stream and publish

```elixir
{:ok, conn} = AMQP.Connection.open("amqp://guest:guest@localhost:5672")
{:ok, chan} = AMQP.Channel.open(conn)

# declare a stream with retention policy
{:ok, _} = AMQP.Queue.declare(chan, "events",
  durable: true,
  arguments: [
    {"x-queue-type", :longstr, "stream"},
    {"x-max-length-bytes", :long, 104_857_600},  # 100 MB
    {"x-max-age", :longstr, "24h"}
  ]
)

# publish some events
for i <- 1..20 do
  :ok = AMQP.Basic.publish(chan, "", "events", "event-#{i}",
    persistent: true,
    timestamp: System.system_time(:second)
  )
end
IO.puts("Published 20 events to the stream")
```

#### consume from the beginning

```elixir
# set prefetch — required for stream consumption via AMQP
:ok = AMQP.Basic.qos(chan, prefetch_count: 10)

# consume from offset "first" — start at the beginning of the stream
{:ok, _consumer_tag} = AMQP.Basic.consume(chan, "events", nil,
  no_ack: false,
  arguments: [{"x-stream-offset", :longstr, "first"}]
)

# receive messages
for _ <- 1..20 do
  receive do
    {:basic_deliver, payload, %{delivery_tag: tag, headers: headers}} ->
      # extract the stream offset from headers
      offset = case headers do
        nil -> "?"
        _ ->
          case List.keyfind(headers, "x-stream-offset", 0) do
            {"x-stream-offset", _, val} -> val
            nil -> "?"
          end
      end
      IO.puts("Offset #{offset}: #{payload}")
      # ack to allow the broker to send more messages (flow control)
      AMQP.Basic.ack(chan, tag)
  after
    5000 -> IO.puts("Timeout waiting for message")
  end
end
```

#### consume from a specific offset

```elixir
# cancel the previous consumer
AMQP.Basic.cancel(chan, consumer_tag)

# consume from offset 10 (0-based)
{:ok, _} = AMQP.Basic.consume(chan, "events", nil,
  no_ack: false,
  arguments: [{"x-stream-offset", :long, 10}]
)

receive do
  {:basic_deliver, payload, _meta} ->
    IO.puts("From offset 10: #{payload}")
    # should print "event-11" (offset 10 = 11th message)
end
```

#### consume from a timestamp

```elixir
# consume messages published in the last 5 minutes
five_minutes_ago = System.system_time(:second) - 300

{:ok, _} = AMQP.Basic.consume(chan, "events", nil,
  no_ack: false,
  arguments: [{"x-stream-offset", :timestamp, five_minutes_ago}]
)

# receive messages published after that timestamp
receive do
  {:basic_deliver, payload, _meta} ->
    IO.puts("Recent: #{payload}")
end

AMQP.Channel.close(chan)
AMQP.Connection.close(conn)
```

### node.js (amqplib)

```bash
cd nodejs/rabbitmq-katas
npx tsx
```

#### declare and publish

```javascript
import amqplib from "amqplib";

async function publishToStream() {
  const conn = await amqplib.connect("amqp://guest:guest@localhost:5672");
  const ch = await conn.createChannel();

  // declare a stream
  await ch.assertQueue("events", {
    durable: true,
    arguments: {
      "x-queue-type": "stream",
      "x-max-length-bytes": 104857600,  // 100 MB
      "x-max-age": "24h",
    },
  });

  // publish 20 events
  for (let i = 1; i <= 20; i++) {
    ch.sendToQueue("events", Buffer.from(`event-${i}`), {
      persistent: true,
      timestamp: Math.floor(Date.now() / 1000),
    });
  }

  console.log("Published 20 events to the stream");
  await ch.close();
  await conn.close();
}

publishToStream();
```

#### consume from the beginning (fan-out — each consumer sees all messages)

```javascript
import amqplib from "amqplib";

async function consumeStream(consumerName, offset) {
  const conn = await amqplib.connect("amqp://guest:guest@localhost:5672");
  const ch = await conn.createChannel();

  // prefetch is required for stream consumption
  ch.prefetch(10);

  await ch.assertQueue("events", {
    durable: true,
    arguments: {
      "x-queue-type": "stream",
      "x-max-length-bytes": 104857600,
      "x-max-age": "24h",
    },
  });

  let count = 0;
  ch.consume("events", (msg) => {
    if (!msg) return;
    count++;
    const streamOffset = msg.properties.headers?.["x-stream-offset"];
    console.log(`[${consumerName}] offset=${streamOffset}: ${msg.content.toString()}`);
    ch.ack(msg);  // ack for flow control, not removal

    if (count >= 20) {
      console.log(`[${consumerName}] received all 20 messages`);
    }
  }, {
    arguments: { "x-stream-offset": offset },
  });

  console.log(`[${consumerName}] consuming from offset "${offset}"`);
}

// two independent consumers reading the same stream — both see all messages
consumeStream("analytics", "first");
consumeStream("audit-log", "first");
```

#### consume from a timestamp

```javascript
import amqplib from "amqplib";

async function consumeFromTimestamp() {
  const conn = await amqplib.connect("amqp://guest:guest@localhost:5672");
  const ch = await conn.createChannel();
  ch.prefetch(10);

  const fiveMinutesAgo = Math.floor(Date.now() / 1000) - 300;

  ch.consume("events", (msg) => {
    if (!msg) return;
    console.log(`Recent: ${msg.content.toString()}`);
    ch.ack(msg);
  }, {
    arguments: {
      // timestamp offset — receives messages from this point forward
      "x-stream-offset": { "!": "timestamp", value: fiveMinutesAgo },
    },
  });

  console.log(`Consuming events from the last 5 minutes`);
}

consumeFromTimestamp();
```

### python (pika)

```bash
cd python/rabbitmq-katas
source .venv/bin/activate
python3
```

#### declare and publish

```python
import pika
import time

connection = pika.BlockingConnection(
    pika.ConnectionParameters(host="localhost", port=5672,
                              credentials=pika.PlainCredentials("guest", "guest"))
)
channel = connection.channel()

# declare a stream
channel.queue_declare(
    queue="events",
    durable=True,
    arguments={
        "x-queue-type": "stream",
        "x-max-length-bytes": 104857600,  # 100 MB
        "x-max-age": "24h",
    },
)

# publish 20 events
for i in range(1, 21):
    channel.basic_publish(
        exchange="",
        routing_key="events",
        body=f"event-{i}",
        properties=pika.BasicProperties(
            delivery_mode=2,
            timestamp=int(time.time()),
        ),
    )

print("Published 20 events to the stream")
connection.close()
```

#### consume from the beginning

```python
import pika

connection = pika.BlockingConnection(
    pika.ConnectionParameters(host="localhost", port=5672,
                              credentials=pika.PlainCredentials("guest", "guest"))
)
channel = connection.channel()

# prefetch is required for streams
channel.basic_qos(prefetch_count=10)

count = 0

def on_message(ch, method, properties, body):
    global count
    count += 1
    headers = properties.headers or {}
    offset = headers.get("x-stream-offset", "?")
    print(f"Offset {offset}: {body.decode()}")
    ch.basic_ack(delivery_tag=method.delivery_tag)

    if count >= 20:
        print("Received all 20 messages")
        ch.stop_consuming()

channel.basic_consume(
    queue="events",
    on_message_callback=on_message,
    auto_ack=False,
    arguments={"x-stream-offset": "first"},
)

print("Consuming from offset 'first'...")
channel.start_consuming()
connection.close()
```

#### consume from a specific offset

```python
import pika

connection = pika.BlockingConnection(
    pika.ConnectionParameters(host="localhost", port=5672,
                              credentials=pika.PlainCredentials("guest", "guest"))
)
channel = connection.channel()
channel.basic_qos(prefetch_count=10)

def on_message(ch, method, properties, body):
    headers = properties.headers or {}
    offset = headers.get("x-stream-offset", "?")
    print(f"Offset {offset}: {body.decode()}")
    ch.basic_ack(delivery_tag=method.delivery_tag)
    ch.stop_consuming()

# start from offset 15
channel.basic_consume(
    queue="events",
    on_message_callback=on_message,
    auto_ack=False,
    arguments={"x-stream-offset": 15},
)

print("Consuming from offset 15...")
channel.start_consuming()
connection.close()
```

#### fan-out: two independent consumers on the same stream

```python
import pika
import threading

def create_consumer(name, offset):
    connection = pika.BlockingConnection(
        pika.ConnectionParameters(host="localhost", port=5672,
                                  credentials=pika.PlainCredentials("guest", "guest"))
    )
    channel = connection.channel()
    channel.basic_qos(prefetch_count=10)

    count = 0

    def on_message(ch, method, properties, body):
        nonlocal count
        count += 1
        print(f"[{name}] {body.decode()}")
        ch.basic_ack(delivery_tag=method.delivery_tag)
        if count >= 20:
            ch.stop_consuming()

    channel.basic_consume(
        queue="events",
        on_message_callback=on_message,
        auto_ack=False,
        arguments={"x-stream-offset": offset},
    )

    print(f"[{name}] consuming from '{offset}'")
    channel.start_consuming()
    connection.close()
    print(f"[{name}] done — received {count} messages")

# each consumer independently reads all 20 messages
t1 = threading.Thread(target=create_consumer, args=("analytics", "first"))
t2 = threading.Thread(target=create_consumer, args=("audit-log", "first"))
t1.start()
t2.start()
t1.join()
t2.join()
print("Both consumers received all messages independently")
```

## validation

### verify stream type and message retention

```bash
docker compose exec rabbitmq rabbitmqctl list_queues name type messages
# events   stream   20  (messages are retained, not removed on consume)

# consume messages — then check again
# ... run the consumer above ...
docker compose exec rabbitmq rabbitmqctl list_queues name type messages
# events   stream   20  (still 20 — messages are not removed)
```

### verify fan-out behavior

Run two consumers in separate terminals. Both should receive all 20 messages. In the management UI, the **Consumers** section of the `events` queue should show 2 consumers with independent offsets.

```bash
# check consumer count
curl -s -u guest:guest http://localhost:15672/api/queues/%2f/events | python3 -m json.tool | grep consumers
```

### verify retention policy

```bash
# publish enough data to exceed the retention policy
# then check that old segments are deleted
docker compose exec rabbitmq rabbitmqctl list_queues name type messages \
  arguments.x-max-length-bytes arguments.x-max-age
```

### verify offset-based consumption

Run the "consume from offset 15" example. It should start reading from event-16 (offset 15 is the 16th message, 0-based). This proves the consumer can seek to any point in the stream.

## failure modes and tradeoffs

| failure | symptom | mitigation |
|---------|---------|------------|
| no prefetch set | broker may push the entire stream to the consumer, causing OOM | always set `basic.qos` with a reasonable `prefetch_count` (10-100) |
| treating stream like a queue | expecting messages to disappear after ack | understand that ack is for flow control only; messages persist until retention evicts them |
| auto_ack: true on a stream | `PRECONDITION_FAILED` — streams require manual ack via AMQP | always set `auto_ack: false` (or `no_ack: false`) |
| no retention policy | stream grows unbounded until disk is full | always set `x-max-length-bytes` or `x-max-age` |
| offset "first" on a huge stream | consumer starts from the very beginning — may take a long time | use `next` for live tailing, or a timestamp for recent history |
| consumer does not store its offset | on restart, consumer re-reads from the beginning (or wherever it starts) | store the last processed offset externally (database, Redis) and resume from there |
| using AMQP for high-throughput streams | AMQP overhead per message is higher than the native stream protocol | use the `rabbitmq-stream` protocol with a dedicated stream client for production throughput |

> **Caution**: Streams do not support `basic.nack` or `basic.reject` with `requeue: true` in the traditional sense. There is no concept of requeuing a message in a stream. If your consumer encounters a bad message, it must handle the error itself (skip, retry in application code, or log and move on). This is fundamentally different from queue-based consumption.

## stretch goal

1. Publish 1000 events to the `events` stream with timestamps over a 10-second period.
2. Start three independent consumers: one from `first`, one from `last`, one from a timestamp 5 seconds ago.
3. Verify that the `first` consumer sees all 1000 events, the `last` consumer sees only the most recent batch, and the timestamp consumer sees approximately the last 500.
4. Delete and re-create the stream with `x-max-age: 5s`. Publish 1000 events over 10 seconds, then wait 10 seconds. Verify that only the most recent 5 seconds of events remain.
5. If you have a stream client library available (e.g., `rstream` for Python, `rabbitmq-stream-js-client` for Node.js), try consuming the same stream via the native stream protocol on port 5552 and compare throughput.
