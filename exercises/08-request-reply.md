# 08 — request/reply (RPC)

[Previous: 07-topics](07-topics.md) | [Next: 09-message-properties](09-message-properties.md)

## objective

Implement the **request/reply (RPC) pattern** over RabbitMQ using `reply_to` queues and `correlation_id` properties, so that a client can send a request message and receive a correlated response asynchronously through the broker.

## technical explanation

RabbitMQ is not inherently request/reply — it is fire-and-forget by default. To build RPC on top of it, we use two AMQP message properties:

- **`reply_to`** — the client creates a private queue (typically exclusive, auto-delete) and sets `reply_to` to that queue's name. The server reads this property and publishes the response to that queue.
- **`correlation_id`** — a unique identifier (usually a UUID) attached to the request. The server copies it into the response. The client uses it to match responses to outstanding requests.

### how it works

```
Client                                     Server
  |                                          |
  |  1. declare exclusive queue (reply_q)    |
  |  2. publish request to "rpc_queue"       |
  |     properties:                          |
  |       reply_to = reply_q                 |
  |       correlation_id = "abc-123"         |
  |                                          |
  |  ---- request ----> [rpc_queue] -------> |
  |                                          | 3. process request
  |                                          | 4. publish response to reply_q
  |                                          |    properties:
  |                                          |      correlation_id = "abc-123"
  |                                          |
  |  <---- response --- [reply_q] <--------- |
  |                                          |
  |  5. match correlation_id, handle result  |
```

### key concepts

- **Exclusive reply queue** — each client creates its own reply queue. Exclusive queues are auto-deleted when the connection closes, so there is no cleanup burden.
- **Correlation ID** — essential when a client has multiple outstanding requests. Even with a single outstanding request, always set it (future-proofing).
- **Timeout handling** — the client must implement a timeout. If the server is down or slow, the client should not block forever.
- **Direct reply-to** — RabbitMQ provides a pseudo-queue `amq.rabbitmq.reply-to` that avoids creating a real queue per client. The broker routes replies directly to the client's channel. This is lower overhead but only works within a single connection.

### why use RPC over a broker?

- **Decoupling** — the client does not need to know the server's address. Servers can be added/removed without changing clients.
- **Load balancing** — multiple servers can consume from `rpc_queue`. RabbitMQ distributes requests round-robin.
- **Resilience** — if a server crashes, the unacknowledged request is redelivered to another server (with manual ack).

## getting started

### 1. set up the RPC queue

```bash
# declare the rpc queue via management API
curl -u guest:guest -X PUT http://localhost:15672/api/queues/%2f/rpc_queue \
  -H "content-type: application/json" \
  -d '{"durable":true}'
```

### 2. monitor activity

```bash
# watch queues
docker compose exec rabbitmq rabbitmqctl list_queues name messages consumers

# watch channels and their consumer counts
docker compose exec rabbitmq rabbitmqctl list_channels pid consumer_count confirm
```

### 3. management UI

Open http://localhost:15672. Navigate to **Queues > rpc_queue** to watch messages arrive and get consumed. Temporary reply queues will appear briefly under Queues as well (with auto-generated names).

## live coding

### elixir (amqp library)

```bash
cd elixir/rabbitmq-katas
iex -S mix
```

#### server

```elixir
{:ok, conn} = AMQP.Connection.open("amqp://guest:guest@localhost:5672")
{:ok, chan} = AMQP.Channel.open(conn)

AMQP.Queue.declare(chan, "rpc_queue", durable: true)
AMQP.Basic.qos(chan, prefetch_count: 1)
AMQP.Basic.consume(chan, "rpc_queue")

IO.puts("RPC server waiting for requests...")

defmodule FibServer do
  def fib(0), do: 0
  def fib(1), do: 1
  def fib(n) when n > 1, do: fib(n - 1) + fib(n - 2)
end

loop = fn loop ->
  receive do
    {:basic_deliver, payload, meta} ->
      n = String.to_integer(payload)
      IO.puts("received request: fib(#{n})")

      result = FibServer.fib(n) |> Integer.to_string()

      AMQP.Basic.publish(chan, "", meta.reply_to, result,
        correlation_id: meta.correlation_id
      )
      AMQP.Basic.ack(chan, meta.delivery_tag)

      IO.puts("sent response: #{result}")
      loop.(loop)

    {:basic_consume_ok, _} ->
      loop.(loop)
  end
end

loop.(loop)
```

#### client

```elixir
{:ok, conn} = AMQP.Connection.open("amqp://guest:guest@localhost:5672")
{:ok, chan} = AMQP.Channel.open(conn)

# create exclusive reply queue
{:ok, %{queue: reply_queue}} = AMQP.Queue.declare(chan, "", exclusive: true)
AMQP.Basic.consume(chan, reply_queue, nil, no_ack: true)

correlation_id = :crypto.strong_rand_bytes(16) |> Base.encode16()

# publish request
AMQP.Basic.publish(chan, "", "rpc_queue", "30",
  reply_to: reply_queue,
  correlation_id: correlation_id
)

IO.puts("sent request: fib(30), correlation_id=#{correlation_id}")

# wait for response with timeout
receive do
  {:basic_deliver, payload, %{correlation_id: ^correlation_id}} ->
    IO.puts("received response: #{payload}")
after
  5_000 ->
    IO.puts("timeout: no response within 5 seconds")
end

AMQP.Connection.close(conn)
```

#### client using direct reply-to

```elixir
{:ok, conn} = AMQP.Connection.open("amqp://guest:guest@localhost:5672")
{:ok, chan} = AMQP.Channel.open(conn)

# use the pseudo-queue for direct reply-to (no real queue created)
AMQP.Basic.consume(chan, "amq.rabbitmq.reply-to", nil, no_ack: true)

correlation_id = :crypto.strong_rand_bytes(16) |> Base.encode16()

AMQP.Basic.publish(chan, "", "rpc_queue", "20",
  reply_to: "amq.rabbitmq.reply-to",
  correlation_id: correlation_id
)

IO.puts("sent request via direct reply-to: fib(20), correlation_id=#{correlation_id}")

receive do
  {:basic_deliver, payload, %{correlation_id: ^correlation_id}} ->
    IO.puts("received response: #{payload}")
after
  5_000 ->
    IO.puts("timeout: no response within 5 seconds")
end

AMQP.Connection.close(conn)
```

### node.js (amqplib)

```bash
cd nodejs/rabbitmq-katas
npx tsx src/rpc-server.ts   # server
npx tsx src/rpc-client.ts   # client (separate terminal)
```

#### server

```typescript
import amqplib from "amqplib";

const conn = await amqplib.connect("amqp://guest:guest@localhost:5672");
const ch = await conn.createChannel();

await ch.assertQueue("rpc_queue", { durable: true });
await ch.prefetch(1);

function fib(n: number): number {
  if (n <= 1) return n;
  return fib(n - 1) + fib(n - 2);
}

console.log("RPC server waiting for requests...");

ch.consume("rpc_queue", (msg) => {
  if (!msg) return;

  const n = parseInt(msg.content.toString(), 10);
  console.log(`received request: fib(${n})`);

  const result = fib(n).toString();

  ch.sendToQueue(msg.properties.replyTo, Buffer.from(result), {
    correlationId: msg.properties.correlationId,
  });

  ch.ack(msg);
  console.log(`sent response: ${result}`);
});
```

#### client

```typescript
import amqplib from "amqplib";
import { randomUUID } from "crypto";

const conn = await amqplib.connect("amqp://guest:guest@localhost:5672");
const ch = await conn.createChannel();

const { queue: replyQueue } = await ch.assertQueue("", { exclusive: true });
const correlationId = randomUUID();

// set up a timeout
const timeout = setTimeout(() => {
  console.error("timeout: no response within 5 seconds");
  conn.close();
  process.exit(1);
}, 5000);

// listen for the response
ch.consume(replyQueue, (msg) => {
  if (!msg) return;
  if (msg.properties.correlationId === correlationId) {
    console.log(`received response: ${msg.content.toString()}`);
    clearTimeout(timeout);
    conn.close();
  }
}, { noAck: true });

// send the request
ch.sendToQueue("rpc_queue", Buffer.from("30"), {
  replyTo: replyQueue,
  correlationId,
});

console.log(`sent request: fib(30), correlationId=${correlationId}`);
```

### python (pika)

```bash
cd python/rabbitmq-katas
source .venv/bin/activate
python3
```

#### server

```python
import pika

connection = pika.BlockingConnection(pika.ConnectionParameters("localhost"))
channel = connection.channel()

channel.queue_declare(queue="rpc_queue", durable=True)
channel.basic_qos(prefetch_count=1)

def fib(n):
    if n <= 1:
        return n
    return fib(n - 1) + fib(n - 2)

def on_request(ch, method, properties, body):
    n = int(body.decode())
    print(f"received request: fib({n})")

    result = str(fib(n))

    ch.basic_publish(
        exchange="",
        routing_key=properties.reply_to,
        body=result,
        properties=pika.BasicProperties(
            correlation_id=properties.correlation_id,
        ),
    )
    ch.basic_ack(delivery_tag=method.delivery_tag)
    print(f"sent response: {result}")

channel.basic_consume(queue="rpc_queue", on_message_callback=on_request)

print("RPC server waiting for requests...")
channel.start_consuming()
```

#### client

```python
import pika
import uuid

connection = pika.BlockingConnection(pika.ConnectionParameters("localhost"))
channel = connection.channel()

# create exclusive reply queue
result = channel.queue_declare(queue="", exclusive=True)
reply_queue = result.method.queue

correlation_id = str(uuid.uuid4())
response = None

def on_response(ch, method, properties, body):
    global response
    if properties.correlation_id == correlation_id:
        response = body.decode()

channel.basic_consume(queue=reply_queue, on_message_callback=on_response, auto_ack=True)

# send the request
channel.basic_publish(
    exchange="",
    routing_key="rpc_queue",
    body="30",
    properties=pika.BasicProperties(
        reply_to=reply_queue,
        correlation_id=correlation_id,
    ),
)

print(f"sent request: fib(30), correlation_id={correlation_id}")

# poll with timeout
connection.process_data_events(time_limit=5)

if response:
    print(f"received response: {response}")
else:
    print("timeout: no response within 5 seconds")

connection.close()
```

## validation

1. Start the RPC server in one terminal.
2. Run the client in another terminal.
3. Verify the client prints the Fibonacci result (fib(30) = 832040).
4. Confirm the correlation_id in the response matches the request.

```bash
# verify the rpc_queue exists and has a consumer
docker compose exec rabbitmq rabbitmqctl list_queues name messages consumers

# watch for the temporary reply queue appearing and disappearing
watch -n 0.5 'docker compose exec rabbitmq rabbitmqctl list_queues name messages consumers 2>/dev/null'

# check via management API
curl -s -u guest:guest http://localhost:15672/api/queues/%2f/rpc_queue | python3 -m json.tool
```

## failure modes and tradeoffs

| scenario | what happens | mitigation |
|----------|-------------|------------|
| Server crashes before sending reply | Client blocks until timeout. Request may be redelivered to another server (if manual ack and another consumer exists). | Always implement client-side timeout. Use manual ack on the server so unprocessed requests are redelivered. |
| Client disconnects before receiving reply | Reply queue (exclusive) is auto-deleted. Server's reply publish goes to a nonexistent queue and is silently discarded. | This is usually acceptable. If the client is gone, nobody needs the response. |
| Multiple outstanding requests, wrong correlation_id matching | Responses are delivered to the reply queue in arrival order, which may not match request order. | Always filter by `correlation_id`. Never assume ordering. |
| Slow server with no timeout | Client hangs indefinitely. | Always set a timeout. In production, use circuit breakers. |
| Using RPC when fire-and-forget suffices | Added latency and complexity for no benefit. RPC over a broker is slower than direct HTTP or gRPC. | Use RPC over RabbitMQ only when you need decoupling, load balancing across workers, or resilience to server unavailability. |

> **Caution:** RPC over a broker adds **latency** compared to direct network calls (HTTP, gRPC). The message must travel client -> broker -> server -> broker -> client. Use this pattern only when the decoupling, load-balancing, or resilience benefits justify the extra hop.

> **Tip:** Always set `correlation_id` even if you currently have only one outstanding request at a time. Your code will inevitably evolve to handle concurrent requests, and retrofitting correlation_id matching is error-prone.

> **Note:** Consider using **direct reply-to** (`amq.rabbitmq.reply-to`) for lower overhead. This pseudo-queue avoids creating a real queue per client. The broker routes replies directly back through the client's channel. The tradeoff is that it only works within a single connection and cannot survive a reconnect.

## stretch goal

Build a **parallel RPC client** that sends 5 Fibonacci requests concurrently (fib(10), fib(20), fib(30), fib(35), fib(40)) with different correlation IDs, all sharing a single reply queue. Collect responses as they arrive and match them by correlation_id. Print each result as it comes in, with the elapsed time. Then start a second RPC server instance and observe how requests are load-balanced across both servers (round-robin via the shared `rpc_queue`).
