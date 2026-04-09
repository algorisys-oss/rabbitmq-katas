# 16 — reliability under failure

[Previous: 15 — persistence and durability](15-persistence-and-durability.md) | [Next: 17 — quorum queues](17-quorum-queues.md)

## objective

Achieve at-least-once delivery by combining persistent messages, publisher confirms, and manual consumer acknowledgements. Understand why exactly-once delivery is not a RabbitMQ feature and design consumers to be idempotent.

## technical explanation

### the delivery guarantee spectrum

| guarantee | meaning | RabbitMQ support |
|-----------|---------|-----------------|
| at-most-once | fire and forget — message may be lost | yes (default with auto-ack, transient messages) |
| at-least-once | message is delivered one or more times — never lost, but may be duplicated | yes (persistent + confirms + manual ack) |
| exactly-once | message is delivered once and only once | **no** — not achievable in a distributed system without end-to-end application-level deduplication |

At-least-once delivery requires three things working together:

1. **Persistent messages** — the message survives a broker restart because it is written to disk.
2. **Publisher confirms** — the broker tells the publisher "I have accepted responsibility for this message" (written to disk and/or delivered to a quorum of replicas).
3. **Manual consumer acknowledgements** — the consumer tells the broker "I have finished processing this message" only after the work is complete.

If any one of these three is missing, you have a gap where messages can be lost.

### publisher confirms

When a channel is put into confirm mode (`confirm.select`), the broker assigns a monotonically increasing sequence number (delivery tag) to every published message. The broker sends `basic.ack` back to the publisher when it has taken responsibility for the message:

- For transient messages on a classic queue: after the message is enqueued.
- For persistent messages on a classic queue: after the message is written to disk.
- For quorum queues: after a majority of replicas have written the message.

If the broker cannot handle the message (e.g., an internal error), it sends `basic.nack`.

### consumer acknowledgements and redelivery

When `auto_ack` (or `no_ack`) is false, the consumer must explicitly acknowledge each message:

- `basic.ack` — "I processed this successfully, remove it from the queue."
- `basic.nack` or `basic.reject` — "I could not process this, requeue it (or dead-letter it)."

If the consumer's connection drops before it sends an ack, the broker redelivers the message to another consumer (or the same consumer after reconnection). The redelivered message has the `redelivered` flag set to `true` in the `basic.deliver` method.

### idempotency

Because at-least-once delivery means duplicates are possible, consumers must be idempotent. Common strategies:

- **Message ID deduplication** — include a unique `message_id` in the message properties. The consumer checks a deduplication store (Redis, database unique constraint, in-memory set with TTL) before processing.
- **Natural idempotency** — design operations to be safe when repeated. For example, `SET balance = 100` is idempotent; `SET balance = balance + 10` is not.
- **Idempotency keys** — the publisher assigns a business-level key (e.g., `order-12345-payment`) and the consumer uses it as a database unique constraint.

### connection recovery

Network blips, broker restarts, and load-balancer failovers all cause connection drops. A robust client must:

1. Detect the connection loss (heartbeat timeout, socket error).
2. Reconnect with exponential backoff.
3. Re-open channels, re-declare topology (exchanges, queues, bindings), and re-register consumers.
4. Resume publisher confirm tracking (unconfirmed messages must be re-published).

Most client libraries provide automatic recovery features:

| library | recovery mechanism |
|---------|-------------------|
| amqplib (Node.js) | manual — listen for `close`/`error` events and reconnect |
| pika (Python) | `pika.BlockingConnection` does not auto-recover; use `pika.SelectConnection` with reconnection logic or a wrapper library |
| amqp (Elixir) | manual — monitor the connection process and restart via supervisor |

### network partitions

When nodes in a cluster lose connectivity, the cluster enters a network partition state. Depending on the partition handling mode (`ignore`, `pause_minority`, `autoheal`), some nodes may stop accepting connections or discard their state on rejoin. During a partition:

- Clients connected to different sides of the partition may publish messages to divergent copies of a queue.
- Messages published to the minority side may be lost when the partition heals (depending on mode).
- Publisher confirms may be delayed or lost.

> **Caution**: RabbitMQ does NOT guarantee exactly-once delivery. Even with persistent messages, confirms, and manual acks, there are windows where duplicates occur. The publisher may time out waiting for a confirm and re-publish, or the consumer may crash after processing but before acking. Always design consumers to be idempotent.

> **Tip**: Use the `redelivered` flag on `basic.deliver` to detect potential duplicates. When `redelivered` is `true`, the message has been delivered before (the previous consumer may or may not have processed it). This flag is useful for logging and monitoring, but it is not sufficient for deduplication — a message can be a duplicate even when `redelivered` is `false` (if the publisher re-published after a confirm timeout).

> **Note**: Connection drops can cause duplicate deliveries even with publisher confirms. The broker may have confirmed the message but the confirm was lost in transit. The publisher, not having received the confirm, re-publishes. Now the queue has two copies.

## getting started

### 1. verify the broker is running

```bash
docker compose up -d
docker compose exec rabbitmq rabbitmqctl await_startup
```

### 2. explore delivery persistence with rabbitmqctl

```bash
# declare a durable queue via the management API
curl -s -u guest:guest -X PUT \
  -H "content-type: application/json" \
  -d '{"durable": true, "auto_delete": false}' \
  http://localhost:15672/api/queues/%2f/reliability-test

# publish a persistent message via the management API
curl -s -u guest:guest -X POST \
  -H "content-type: application/json" \
  -d '{"properties":{"delivery_mode":2, "message_id":"msg-001"},"routing_key":"reliability-test","payload":"persistent message","payload_encoding":"string"}' \
  http://localhost:15672/api/exchanges/%2f/amq.default/publish

# verify the message is queued
docker compose exec rabbitmq rabbitmqctl list_queues name messages durable

# restart the broker and verify the message survives
docker compose restart rabbitmq
docker compose exec rabbitmq rabbitmqctl await_startup
docker compose exec rabbitmq rabbitmqctl list_queues name messages durable
# the message should still be there because the queue is durable and the message is persistent
```

### 3. observe redelivery in the management UI

1. Open [http://localhost:15672](http://localhost:15672).
2. Go to **Queues** > `reliability-test` > **Get messages**.
3. Set **Ack Mode** to `Nack message requeue true` and click **Get Message(s)**.
4. Notice the message is still in the queue. Get it again — the `redelivered` property is now `true`.

## live coding

### elixir (amqp library)

```bash
cd elixir/rabbitmq-katas
iex -S mix
```

#### publisher with confirms

```elixir
# open connection and channel
{:ok, conn} = AMQP.Connection.open("amqp://guest:guest@localhost:5672")
{:ok, chan} = AMQP.Channel.open(conn)

# declare a durable queue
{:ok, _} = AMQP.Queue.declare(chan, "reliable-work", durable: true)

# enable publisher confirms on this channel
:ok = AMQP.Confirm.select(chan)

# register a confirm handler
AMQP.Confirm.register_handler(chan, self())

# publish a persistent message with a message_id for deduplication
:ok = AMQP.Basic.publish(chan, "", "reliable-work",
  "order-12345",
  persistent: true,
  message_id: "order-12345-v1",
  content_type: "text/plain"
)

# wait for the broker to confirm
receive do
  {:basic_ack, delivery_tag, _multiple} ->
    IO.puts("Broker confirmed message #{delivery_tag} — safe on disk")
  {:basic_nack, delivery_tag, _multiple} ->
    IO.puts("Broker nacked message #{delivery_tag} — must re-publish!")
after
  5000 ->
    IO.puts("Confirm timeout — broker may be overloaded, re-publish with backoff")
end
```

#### idempotent consumer with manual ack

```elixir
# simple in-memory deduplication set (use Redis or a DB in production)
seen = :ets.new(:seen_messages, [:set, :public])

{:ok, _consumer_tag} = AMQP.Basic.consume(chan, "reliable-work")

receive do
  {:basic_deliver, payload, %{delivery_tag: tag, message_id: msg_id, redelivered: redelivered}} ->
    if redelivered, do: IO.puts("WARNING: redelivered message #{msg_id}")

    case :ets.lookup(seen, msg_id) do
      [{^msg_id, _}] ->
        IO.puts("Duplicate #{msg_id} — skipping, acking to remove from queue")
        AMQP.Basic.ack(chan, tag)

      [] ->
        IO.puts("Processing #{msg_id}: #{payload}")
        # ... do the actual work here ...
        :ets.insert(seen, {msg_id, true})
        AMQP.Basic.ack(chan, tag)
    end
end

# clean up
AMQP.Channel.close(chan)
AMQP.Connection.close(conn)
```

#### connection recovery with a supervisor

```elixir
# In a real application, wrap the connection in a GenServer under a supervisor.
# Sketch of a recovery-aware consumer:

defmodule ReliableConsumer do
  use GenServer

  def start_link(opts) do
    GenServer.start_link(__MODULE__, opts, name: __MODULE__)
  end

  def init(_opts) do
    send(self(), :connect)
    {:ok, %{conn: nil, chan: nil}}
  end

  def handle_info(:connect, state) do
    case AMQP.Connection.open("amqp://guest:guest@localhost:5672") do
      {:ok, conn} ->
        # monitor the connection process so we get notified if it dies
        Process.monitor(conn.pid)
        {:ok, chan} = AMQP.Channel.open(conn)
        {:ok, _} = AMQP.Queue.declare(chan, "reliable-work", durable: true)
        {:ok, _} = AMQP.Basic.consume(chan, "reliable-work")
        {:noreply, %{conn: conn, chan: chan}}

      {:error, reason} ->
        IO.puts("Connection failed: #{inspect(reason)} — retrying in 5s")
        Process.send_after(self(), :connect, 5_000)
        {:noreply, state}
    end
  end

  # connection process died — reconnect
  def handle_info({:DOWN, _ref, :process, _pid, reason}, state) do
    IO.puts("Connection lost: #{inspect(reason)} — reconnecting")
    Process.send_after(self(), :connect, 1_000)
    {:noreply, %{state | conn: nil, chan: nil}}
  end

  def handle_info({:basic_deliver, payload, meta}, %{chan: chan} = state) do
    IO.puts("Received: #{payload} (redelivered: #{meta.redelivered})")
    # process, then ack
    AMQP.Basic.ack(chan, meta.delivery_tag)
    {:noreply, state}
  end

  def handle_info({:basic_consume_ok, _}, state), do: {:noreply, state}
end
```

### node.js (amqplib)

```bash
cd nodejs/rabbitmq-katas
npx tsx
```

#### publisher with confirms

```javascript
import amqplib from "amqplib";

async function publishWithConfirms() {
  const conn = await amqplib.connect("amqp://guest:guest@localhost:5672");

  // createConfirmChannel enables publisher confirms
  const ch = await conn.createConfirmChannel();

  await ch.assertQueue("reliable-work", { durable: true });

  const messageId = `order-${Date.now()}`;

  // publish a persistent message (deliveryMode: 2)
  ch.publish("", "reliable-work", Buffer.from("order-12345"), {
    persistent: true,
    messageId: messageId,
    contentType: "text/plain",
  }, (err, ok) => {
    if (err) {
      console.error(`Broker nacked message ${messageId}:`, err);
      // re-publish with backoff
    } else {
      console.log(`Broker confirmed message ${messageId} — safe on disk`);
    }
  });

  // waitForConfirms waits until all published messages are confirmed
  await ch.waitForConfirms();
  console.log("All messages confirmed");

  await ch.close();
  await conn.close();
}

publishWithConfirms();
```

#### idempotent consumer with manual ack

```javascript
import amqplib from "amqplib";

async function consumeIdempotent() {
  const conn = await amqplib.connect("amqp://guest:guest@localhost:5672");
  const ch = await conn.createChannel();

  await ch.assertQueue("reliable-work", { durable: true });

  // prefetch 1 — process one message at a time
  ch.prefetch(1);

  // in-memory deduplication set (use Redis or a DB in production)
  const seen = new Set();

  ch.consume("reliable-work", (msg) => {
    if (!msg) return;

    const messageId = msg.properties.messageId;
    const redelivered = msg.fields.redelivered;

    if (redelivered) {
      console.log(`WARNING: redelivered message ${messageId}`);
    }

    if (seen.has(messageId)) {
      console.log(`Duplicate ${messageId} — skipping`);
      ch.ack(msg);
      return;
    }

    console.log(`Processing ${messageId}: ${msg.content.toString()}`);
    // ... do the actual work here ...
    seen.add(messageId);
    ch.ack(msg);
  });

  console.log("Waiting for messages...");
}

consumeIdempotent();
```

#### connection recovery

```javascript
import amqplib from "amqplib";

class ResilientConnection {
  constructor(url) {
    this.url = url;
    this.conn = null;
    this.ch = null;
  }

  async connect() {
    try {
      this.conn = await amqplib.connect(this.url);
      this.conn.on("error", (err) => {
        console.error("Connection error:", err.message);
      });
      this.conn.on("close", () => {
        console.log("Connection closed — reconnecting in 5s");
        setTimeout(() => this.connect(), 5000);
      });

      this.ch = await this.conn.createChannel();
      await this.ch.assertQueue("reliable-work", { durable: true });
      this.ch.prefetch(1);

      this.ch.consume("reliable-work", (msg) => {
        if (!msg) return;
        console.log(`Received: ${msg.content.toString()}`);
        // process then ack
        this.ch.ack(msg);
      });

      console.log("Connected and consuming");
    } catch (err) {
      console.error("Connection failed:", err.message, "— retrying in 5s");
      setTimeout(() => this.connect(), 5000);
    }
  }
}

const client = new ResilientConnection("amqp://guest:guest@localhost:5672");
client.connect();
```

### python (pika)

```bash
cd python/rabbitmq-katas
source .venv/bin/activate
python3
```

#### publisher with confirms

```python
import pika
import uuid

connection = pika.BlockingConnection(
    pika.ConnectionParameters(
        host="localhost", port=5672,
        credentials=pika.PlainCredentials("guest", "guest"),
    )
)
channel = connection.channel()

# declare a durable queue
channel.queue_declare(queue="reliable-work", durable=True)

# enable publisher confirms
channel.confirm_delivery()

message_id = str(uuid.uuid4())

try:
    # publish a persistent message
    channel.basic_publish(
        exchange="",
        routing_key="reliable-work",
        body="order-12345",
        properties=pika.BasicProperties(
            delivery_mode=pika.DeliveryMode.Persistent,  # 2
            message_id=message_id,
            content_type="text/plain",
        ),
    )
    print(f"Broker confirmed message {message_id} — safe on disk")
except pika.exceptions.UnroutableError:
    print(f"Message {message_id} was returned — no matching queue")
except pika.exceptions.NackError:
    print(f"Broker nacked message {message_id} — must re-publish!")

connection.close()
```

#### idempotent consumer with manual ack

```python
import pika

connection = pika.BlockingConnection(
    pika.ConnectionParameters(
        host="localhost", port=5672,
        credentials=pika.PlainCredentials("guest", "guest"),
    )
)
channel = connection.channel()
channel.queue_declare(queue="reliable-work", durable=True)

# prefetch 1 — process one message at a time
channel.basic_qos(prefetch_count=1)

# in-memory dedup set (use Redis or a DB in production)
seen = set()

def on_message(ch, method, properties, body):
    msg_id = properties.message_id
    redelivered = method.redelivered

    if redelivered:
        print(f"WARNING: redelivered message {msg_id}")

    if msg_id in seen:
        print(f"Duplicate {msg_id} — skipping")
        ch.basic_ack(delivery_tag=method.delivery_tag)
        return

    print(f"Processing {msg_id}: {body.decode()}")
    # ... do the actual work here ...
    seen.add(msg_id)
    ch.basic_ack(delivery_tag=method.delivery_tag)

channel.basic_consume(queue="reliable-work", on_message_callback=on_message)
print("Waiting for messages...")
channel.start_consuming()
```

#### connection recovery with retry loop

```python
import pika
import time

def connect_and_consume():
    while True:
        try:
            connection = pika.BlockingConnection(
                pika.ConnectionParameters(
                    host="localhost", port=5672,
                    credentials=pika.PlainCredentials("guest", "guest"),
                    heartbeat=30,
                    connection_attempts=3,
                    retry_delay=5,
                )
            )
            channel = connection.channel()
            channel.queue_declare(queue="reliable-work", durable=True)
            channel.basic_qos(prefetch_count=1)

            def on_message(ch, method, properties, body):
                print(f"Processing: {body.decode()}")
                ch.basic_ack(delivery_tag=method.delivery_tag)

            channel.basic_consume(
                queue="reliable-work", on_message_callback=on_message
            )
            print("Connected — consuming messages")
            channel.start_consuming()

        except pika.exceptions.AMQPConnectionError as e:
            print(f"Connection lost: {e} — reconnecting in 5s")
            time.sleep(5)
        except KeyboardInterrupt:
            print("Shutting down")
            break

connect_and_consume()
```

## validation

### verify persistent messages survive a restart

```bash
# publish a persistent message
curl -s -u guest:guest -X POST \
  -H "content-type: application/json" \
  -d '{"properties":{"delivery_mode":2,"message_id":"survive-test-001"},"routing_key":"reliable-work","payload":"should survive restart","payload_encoding":"string"}' \
  http://localhost:15672/api/exchanges/%2f/amq.default/publish

# check it is queued
docker compose exec rabbitmq rabbitmqctl list_queues name messages
# reliable-work    1

# restart the broker
docker compose restart rabbitmq
docker compose exec rabbitmq rabbitmqctl await_startup

# message should still be there
docker compose exec rabbitmq rabbitmqctl list_queues name messages
# reliable-work    1
```

### verify publisher confirms

Run the publisher code above. You should see a log line confirming the broker acknowledged the message. If you temporarily stop the broker mid-publish, you should see a timeout or nack.

### verify redelivery flag

1. Start the idempotent consumer.
2. Publish a message.
3. While the consumer is processing, kill it (Ctrl+C) before it acks.
4. Restart the consumer — the message should arrive again with `redelivered: true`.

```bash
# check redelivered status via the management API
curl -s -u guest:guest -X POST \
  -H "content-type: application/json" \
  -d '{"count":1,"ackmode":"ack_requeue_true","encoding":"auto"}' \
  http://localhost:15672/api/queues/%2f/reliable-work/get | python3 -m json.tool
# look for "redelivered": true after the second get
```

## failure modes and tradeoffs

| failure | symptom | mitigation |
|---------|---------|------------|
| transient message + broker restart | message is gone after restart | always set `delivery_mode: 2` (persistent) for messages that must not be lost |
| no publisher confirms | publisher assumes success but broker may have dropped the message | enable confirm mode on the channel; track unconfirmed messages |
| auto-ack consumer | message removed from queue on delivery, before processing | use manual ack; ack only after successful processing |
| confirm timeout | publisher does not receive ack or nack within timeout | re-publish the message (accept that duplicates may result) |
| consumer crash after processing but before ack | broker redelivers; consumer processes again | make consumers idempotent using message_id dedup or natural idempotency |
| network partition | split-brain; messages may be duplicated or lost depending on partition mode | use quorum queues (exercise 17); set appropriate partition handling mode |
| in-memory dedup set grows unbounded | OOM in long-running consumer | use a dedup store with TTL (Redis with SETEX, or a rotating time-window set) |

> **Caution**: Do not rely on the `redelivered` flag as your sole deduplication mechanism. A message can be a duplicate even when `redelivered` is `false` — this happens when the publisher re-publishes after a confirm timeout. The flag only indicates the broker has delivered this copy before.

> **Note**: Persistent messages are written to disk, but the write may be buffered by the OS. RabbitMQ calls `fsync` periodically (every few hundred milliseconds). There is a small window where a power failure could lose a recently-persisted message. Publisher confirms close this gap — the confirm is sent only after the message is fsync'd.

## stretch goal

Build a test harness that demonstrates the duplicate delivery window:

1. Start a publisher that sends 100 messages with publisher confirms, using a 1-second confirm timeout.
2. Start a consumer with manual ack that sleeps 2 seconds per message (simulating slow processing).
3. While both are running, restart the broker: `docker compose restart rabbitmq`.
4. Count how many messages the consumer processes in total — it should be more than 100, because some messages are delivered twice (once before the restart, once after redelivery).
5. Add message_id-based deduplication and run the test again. Verify that exactly 100 unique messages are processed despite the restart.
