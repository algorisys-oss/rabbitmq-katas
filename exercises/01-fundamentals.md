# 01 — fundamentals

[Next: 02 — queues](02-queues.md)

## objective

Establish a connection to RabbitMQ, open a channel, publish a message to the default exchange, and consume it from a named queue. Understand the AMQP 0-9-1 model and why channels exist.

## technical explanation

### the AMQP 0-9-1 model

RabbitMQ implements the AMQP 0-9-1 protocol. The core entities are:

- **Connection** — a long-lived TCP socket between your application and the broker (port 5672). Opening a connection involves a TCP handshake, then a protocol-level handshake (credentials, vhost selection, tuning parameters like frame size and heartbeat interval).
- **Channel** — a lightweight, logical session multiplexed over a single connection. All AMQP commands (declare, publish, consume, ack) travel over a channel. You can open hundreds of channels on one connection without extra TCP overhead.
- **Exchange** — a routing agent. Producers publish messages to an exchange, never directly to a queue. The exchange uses rules (bindings) to route messages to zero or more queues.
- **Queue** — a buffer that stores messages until a consumer retrieves them.
- **Binding** — a rule that tells an exchange which queue(s) should receive messages matching a given routing key or pattern.

### connection vs channel

| concern | connection | channel |
|---------|------------|---------|
| transport | TCP socket | virtual, multiplexed over one TCP connection |
| cost | expensive — TLS handshake, SASL auth, tuning negotiation | cheap — a single AMQP frame to open |
| typical count | 1 per application (sometimes 1 per process) | 1 per thread / 1 per concurrent task |
| thread safety | safe to share across threads | **not** thread-safe in most client libraries |

Why channels? Opening a TCP connection per operation would exhaust file descriptors and add latency. Channels give you concurrent, independent workflows over a single socket — the broker tags every frame with a channel number to demultiplex.

### virtual hosts

A virtual host (vhost) is a logical partition inside a single RabbitMQ node. Each vhost has its own set of exchanges, queues, bindings, and permissions. The default vhost is `/`. Vhosts provide namespace isolation — a queue named `orders` in vhost `/staging` is completely separate from `orders` in vhost `/production`.

### the default exchange

Every RabbitMQ vhost has a pre-declared **default exchange** — a direct exchange with an empty name (`""`). Every queue is automatically bound to it with a routing key equal to the queue name. This means you can publish to the default exchange with a routing key of `"my-queue"` and the message lands in the queue named `my-queue` — no explicit binding required.

## getting started

### 1. start the broker

```bash
docker compose up -d
# wait for the readiness check
docker compose exec rabbitmq rabbitmqctl await_startup
```

### 2. explore with rabbitmqctl

```bash
# list open connections (none yet)
docker compose exec rabbitmq rabbitmqctl list_connections name peer_host state

# list channels (none yet)
docker compose exec rabbitmq rabbitmqctl list_channels connection number consumer_count

# list queues (should be empty on a fresh broker)
docker compose exec rabbitmq rabbitmqctl list_queues name messages consumers

# list virtual hosts
docker compose exec rabbitmq rabbitmqctl list_vhosts name
```

### 3. explore the management UI

Open [http://localhost:15672](http://localhost:15672) in your browser. Log in with `guest` / `guest`.

- **Overview** tab — node name, Erlang version, uptime, message rates.
- **Connections** tab — will populate once you connect a client.
- **Channels** tab — channels belonging to each connection.
- **Queues** tab — declared queues and their message counts.

### 4. publish a test message from the management UI

1. Go to **Queues** > **Add a new queue**. Name it `hello`, leave all defaults, click **Add queue**.
2. Click on the `hello` queue. Expand **Publish message**. Set the payload to `"Hello, RabbitMQ!"` and click **Publish message**.
3. Check **Messages: Ready** — it should show `1`.
4. Expand **Get messages**. Set **Ack Mode** to `Ack message requeue false` and click **Get Message(s)**. You should see your payload.

## live coding

### elixir (amqp library)

Start a REPL:

```bash
cd elixir/rabbitmq-katas
iex -S mix
```

```elixir
# open a connection
{:ok, conn} = AMQP.Connection.open("amqp://guest:guest@localhost:5672")

# open a channel
{:ok, chan} = AMQP.Channel.open(conn)

# declare a queue (idempotent — safe to call repeatedly)
{:ok, %{queue: queue_name}} = AMQP.Queue.declare(chan, "hello")

# publish a message to the default exchange with routing key = queue name
:ok = AMQP.Basic.publish(chan, "", "hello", "Hello from Elixir!")

# consume — subscribe to the queue
{:ok, _consumer_tag} = AMQP.Basic.consume(chan, "hello", nil, no_ack: true)

# receive the delivered message
receive do
  {:basic_deliver, payload, _meta} ->
    IO.puts("Received: #{payload}")
end

# clean up
AMQP.Channel.close(chan)
AMQP.Connection.close(conn)
```

> **Tip**: In production Elixir code, wrap the connection and channel lifecycle in a GenServer. The REPL approach here is for learning only.

### node.js (amqplib)

```bash
cd nodejs/rabbitmq-katas
npx tsx
```

```javascript
const amqplib = require("amqplib");

async function main() {
  // open a connection
  const conn = await amqplib.connect("amqp://guest:guest@localhost:5672");

  // open a channel
  const ch = await conn.createChannel();

  // declare the queue
  const q = await ch.assertQueue("hello");
  console.log(`Queue "${q.queue}" has ${q.messageCount} messages`);

  // publish to the default exchange (empty string) with routing key = queue name
  ch.sendToQueue("hello", Buffer.from("Hello from Node.js!"));

  // consume
  ch.consume("hello", (msg) => {
    if (msg) {
      console.log("Received:", msg.content.toString());
      ch.ack(msg);
    }
  });

  // give the consumer a moment to receive, then clean up
  setTimeout(async () => {
    await ch.close();
    await conn.close();
  }, 1000);
}

main();
```

> **Note**: `sendToQueue(queue, content)` is syntactic sugar for `publish("", queue, content)` — it publishes to the default exchange with the queue name as the routing key.

### python (pika)

```bash
cd python/rabbitmq-katas
source .venv/bin/activate
python3
```

```python
import pika

# open a connection
connection = pika.BlockingConnection(
    pika.ConnectionParameters(host="localhost", port=5672,
                              credentials=pika.PlainCredentials("guest", "guest"))
)

# open a channel
channel = connection.channel()

# declare the queue
channel.queue_declare(queue="hello")

# publish to the default exchange
channel.basic_publish(exchange="", routing_key="hello", body="Hello from Python!")
print("Message sent.")

# consume — callback-based
def on_message(ch, method, properties, body):
    print(f"Received: {body.decode()}")
    ch.stop_consuming()  # stop after one message for this demo

channel.basic_consume(queue="hello", on_message_callback=on_message, auto_ack=True)
print("Waiting for messages...")
channel.start_consuming()

# clean up
connection.close()
```

## validation

After running any of the above examples:

```bash
# verify the queue exists and was consumed
docker compose exec rabbitmq rabbitmqctl list_queues name messages consumers

# you should see:
# hello    0    0
# (0 messages remaining, 0 active consumers after the script exits)

# verify via the management API
curl -s -u guest:guest http://localhost:15672/api/queues/%2f/hello | python3 -m json.tool
# look for "messages": 0
```

In the management UI, the **Connections** and **Channels** tabs will show entries while your script is running, and they will disappear once the connection closes.

## failure modes and tradeoffs

| failure | symptom | mitigation |
|---------|---------|------------|
| broker unreachable | `ECONNREFUSED` on port 5672 | verify broker is running (`docker compose ps`), check firewall rules, confirm correct host/port |
| bad credentials | `ACCESS_REFUSED` | check username/password, verify the user exists in the target vhost |
| channel-per-message antipattern | rapid channel churn, high memory use on the broker, connection drops | reuse channels — open one channel per thread/task, not one per publish |
| missing heartbeats | connection appears alive but is actually dead; messages pile up | configure a heartbeat interval (default 60s); most libraries handle heartbeat frames automatically |
| publishing without a queue | messages vanish silently (default exchange drops unroutable messages) | always declare the queue before publishing, or use mandatory flag + return listener |

> **Caution**: Do not open a new channel for every message. Channel creation is cheap relative to a TCP connection, but it still involves a round-trip to the broker. The intended pattern is one long-lived channel per thread or concurrent task.

> **Tip**: One channel per thread/process is the safe pattern. Most AMQP client libraries are **not** thread-safe at the channel level — sharing a single channel across threads causes frame interleaving and protocol errors.

## stretch goal

Open the management UI and watch the **Connections** and **Channels** tabs in real time while your producer and consumer are running. Then open a second consumer on the same queue from a different language. Observe what happens in the **Queues** tab when two consumers compete for messages — this foreshadows exercise 04 (work queues).

Try setting a custom heartbeat interval:

```bash
# Elixir
AMQP.Connection.open("amqp://guest:guest@localhost:5672", heartbeat: 10)

# Node.js
amqplib.connect("amqp://guest:guest@localhost:5672?heartbeat=10")

# Python
pika.ConnectionParameters(host="localhost", heartbeat=10)
```

Then observe the heartbeat frames in `rabbitmqctl list_connections name timeout` — the `timeout` column shows the negotiated heartbeat interval in seconds.
