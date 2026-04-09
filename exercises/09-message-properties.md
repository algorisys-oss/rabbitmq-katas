# 09 — message properties

[Previous: 08-request-reply](08-request-reply.md) | [Next: 10-acknowledgments-and-confirms](10-acknowledgments-and-confirms.md)

## objective

Understand and use the **AMQP message properties** to attach metadata to messages, control persistence, set expiration, and pass custom headers between producers and consumers.

## technical explanation

Every AMQP message has a body (the payload) and a set of **properties** (metadata). These properties are defined by the AMQP 0-9-1 specification and are carried alongside the message through the broker. They are not part of the body — they live in a separate frame.

### the full property list

| property | type | purpose |
|----------|------|---------|
| `content_type` | string | MIME type of the body (e.g., `"application/json"`, `"text/plain"`) |
| `content_encoding` | string | Encoding of the body (e.g., `"utf-8"`, `"gzip"`) |
| `delivery_mode` | integer | `1` = transient (may be lost on broker restart), `2` = persistent (written to disk) |
| `priority` | integer | Message priority, 0-255 (requires a priority queue, see exercise 14) |
| `correlation_id` | string | Used to correlate RPC responses to requests (see exercise 08) |
| `reply_to` | string | Queue name for RPC responses (see exercise 08) |
| `expiration` | string | Per-message TTL in **milliseconds as a string** (e.g., `"60000"` for 60 seconds) |
| `message_id` | string | Application-provided unique ID for the message |
| `timestamp` | integer | Unix timestamp (seconds since epoch) when the message was created |
| `type` | string | Application-defined message type (e.g., `"order.created"`, `"user.signup"`) |
| `user_id` | string | Validated by the broker — must match the authenticated connection user |
| `app_id` | string | Application identifier (e.g., `"billing-service"`, `"inventory-v2"`) |
| `headers` | table | Arbitrary key-value pairs for custom metadata |

### key concepts

- **delivery_mode** — the most commonly used property. `2` (persistent) tells the broker to write the message to disk. Combined with a durable queue, this survives broker restarts. `1` (transient) is faster but messages are lost on restart.
- **expiration** — a **string**, not an integer. This is a common source of bugs. The value is in milliseconds. The broker checks expiration when the message reaches the head of the queue, not on publish. Expired messages in the middle of the queue are not removed until they reach the head.
- **user_id** — the broker validates this property against the authenticated user. If you set `user_id` to `"admin"` but your connection is authenticated as `"guest"`, the broker will reject the publish with a channel error. This is a security feature.
- **headers** — a map of arbitrary key-value pairs. Use headers for metadata that does not fit the standard properties. Headers are also used by **headers exchanges** for routing (exercise 03).

## getting started

### 1. publish a message with properties via management API

```bash
curl -u guest:guest -X POST http://localhost:15672/api/exchanges/%2f/amq.default/publish \
  -H "content-type: application/json" \
  -d '{
    "routing_key": "props_demo",
    "payload": "{\"order_id\": 1001}",
    "payload_encoding": "string",
    "properties": {
      "content_type": "application/json",
      "delivery_mode": 2,
      "message_id": "msg-001",
      "timestamp": 1712700000,
      "app_id": "tutorial",
      "headers": {"region": "us-east", "version": 3}
    }
  }'
```

### 2. read the message back

```bash
# first create the queue
curl -u guest:guest -X PUT http://localhost:15672/api/queues/%2f/props_demo \
  -H "content-type: application/json" \
  -d '{"durable":true}'

# get messages (non-destructive peek)
curl -s -u guest:guest -X POST http://localhost:15672/api/queues/%2f/props_demo/get \
  -H "content-type: application/json" \
  -d '{"count":1,"ackmode":"ack_requeue_true","encoding":"auto"}' | python3 -m json.tool
```

### 3. inspect in the management UI

Open http://localhost:15672, go to **Queues > props_demo > Get Message(s)**. Expand the message to see all properties listed alongside the payload.

## live coding

### elixir (amqp library)

```bash
cd elixir/rabbitmq-katas
iex -S mix
```

#### publishing with properties

```elixir
{:ok, conn} = AMQP.Connection.open("amqp://guest:guest@localhost:5672")
{:ok, chan} = AMQP.Channel.open(conn)

AMQP.Queue.declare(chan, "props_demo", durable: true)

body = Jason.encode!(%{order_id: 1001, item: "widget", quantity: 5})

AMQP.Basic.publish(chan, "", "props_demo", body,
  content_type: "application/json",
  content_encoding: "utf-8",
  delivery_mode: 2,            # persistent
  priority: 0,
  correlation_id: "corr-001",
  reply_to: "my-reply-queue",
  expiration: "60000",         # 60 seconds, must be a string
  message_id: "msg-001",
  timestamp: System.system_time(:second),
  type: "order.created",
  user_id: "guest",            # must match authenticated user
  app_id: "elixir-tutorial",
  headers: [
    {"region", :longstr, "us-east"},
    {"version", :long, 3},
    {"retry_count", :long, 0}
  ]
)

IO.puts("published message with full properties")
```

#### consuming and reading properties

```elixir
{:ok, conn} = AMQP.Connection.open("amqp://guest:guest@localhost:5672")
{:ok, chan} = AMQP.Channel.open(conn)

AMQP.Queue.declare(chan, "props_demo", durable: true)
AMQP.Basic.consume(chan, "props_demo")

receive do
  {:basic_deliver, payload, meta} ->
    IO.puts("--- message received ---")
    IO.puts("body:             #{payload}")
    IO.puts("content_type:     #{meta.content_type}")
    IO.puts("content_encoding: #{meta.content_encoding}")
    IO.puts("delivery_mode:    #{meta.delivery_mode}")
    IO.puts("priority:         #{meta.priority}")
    IO.puts("correlation_id:   #{meta.correlation_id}")
    IO.puts("reply_to:         #{meta.reply_to}")
    IO.puts("expiration:       #{meta.expiration}")
    IO.puts("message_id:       #{meta.message_id}")
    IO.puts("timestamp:        #{meta.timestamp}")
    IO.puts("type:             #{meta.type}")
    IO.puts("user_id:          #{meta.user_id}")
    IO.puts("app_id:           #{meta.app_id}")
    IO.puts("headers:          #{inspect(meta.headers)}")

    AMQP.Basic.ack(chan, meta.delivery_tag)
end
```

### node.js (amqplib)

```bash
cd nodejs/rabbitmq-katas
npx tsx src/message-properties.ts
```

#### publishing with properties

```typescript
import amqplib from "amqplib";

const conn = await amqplib.connect("amqp://guest:guest@localhost:5672");
const ch = await conn.createChannel();

await ch.assertQueue("props_demo", { durable: true });

const body = JSON.stringify({ order_id: 1001, item: "widget", quantity: 5 });

ch.sendToQueue("props_demo", Buffer.from(body), {
  contentType: "application/json",
  contentEncoding: "utf-8",
  deliveryMode: 2,               // persistent
  priority: 0,
  correlationId: "corr-001",
  replyTo: "my-reply-queue",
  expiration: "60000",           // 60 seconds, must be a string
  messageId: "msg-001",
  timestamp: Math.floor(Date.now() / 1000),
  type: "order.created",
  userId: "guest",               // must match authenticated user
  appId: "nodejs-tutorial",
  headers: {
    region: "us-east",
    version: 3,
    retry_count: 0,
  },
});

console.log("published message with full properties");
setTimeout(() => conn.close(), 500);
```

#### consuming and reading properties

```typescript
import amqplib from "amqplib";

const conn = await amqplib.connect("amqp://guest:guest@localhost:5672");
const ch = await conn.createChannel();

await ch.assertQueue("props_demo", { durable: true });

ch.consume("props_demo", (msg) => {
  if (!msg) return;

  const props = msg.properties;
  console.log("--- message received ---");
  console.log("body:             ", msg.content.toString());
  console.log("contentType:      ", props.contentType);
  console.log("contentEncoding:  ", props.contentEncoding);
  console.log("deliveryMode:     ", props.deliveryMode);
  console.log("priority:         ", props.priority);
  console.log("correlationId:    ", props.correlationId);
  console.log("replyTo:          ", props.replyTo);
  console.log("expiration:       ", props.expiration);
  console.log("messageId:        ", props.messageId);
  console.log("timestamp:        ", props.timestamp);
  console.log("type:             ", props.type);
  console.log("userId:           ", props.userId);
  console.log("appId:            ", props.appId);
  console.log("headers:          ", props.headers);

  ch.ack(msg);
});
```

### python (pika)

```bash
cd python/rabbitmq-katas
source .venv/bin/activate
python3
```

#### publishing with properties

```python
import pika
import json
import time

connection = pika.BlockingConnection(pika.ConnectionParameters("localhost"))
channel = connection.channel()

channel.queue_declare(queue="props_demo", durable=True)

body = json.dumps({"order_id": 1001, "item": "widget", "quantity": 5})

properties = pika.BasicProperties(
    content_type="application/json",
    content_encoding="utf-8",
    delivery_mode=2,               # persistent
    priority=0,
    correlation_id="corr-001",
    reply_to="my-reply-queue",
    expiration="60000",            # 60 seconds, must be a string
    message_id="msg-001",
    timestamp=int(time.time()),
    type="order.created",
    user_id="guest",               # must match authenticated user
    app_id="python-tutorial",
    headers={
        "region": "us-east",
        "version": 3,
        "retry_count": 0,
    },
)

channel.basic_publish(exchange="", routing_key="props_demo", body=body, properties=properties)

print("published message with full properties")
connection.close()
```

#### consuming and reading properties

```python
import pika

connection = pika.BlockingConnection(pika.ConnectionParameters("localhost"))
channel = connection.channel()

channel.queue_declare(queue="props_demo", durable=True)

def callback(ch, method, properties, body):
    print("--- message received ---")
    print(f"body:             {body.decode()}")
    print(f"content_type:     {properties.content_type}")
    print(f"content_encoding: {properties.content_encoding}")
    print(f"delivery_mode:    {properties.delivery_mode}")
    print(f"priority:         {properties.priority}")
    print(f"correlation_id:   {properties.correlation_id}")
    print(f"reply_to:         {properties.reply_to}")
    print(f"expiration:       {properties.expiration}")
    print(f"message_id:       {properties.message_id}")
    print(f"timestamp:        {properties.timestamp}")
    print(f"type:             {properties.type}")
    print(f"user_id:          {properties.user_id}")
    print(f"app_id:           {properties.app_id}")
    print(f"headers:          {properties.headers}")
    ch.basic_ack(delivery_tag=method.delivery_tag)

channel.basic_consume(queue="props_demo", on_message_callback=callback)

print("waiting for messages...")
channel.start_consuming()
```

## validation

1. Publish a message with all properties set using any of the three languages.
2. Consume the message and verify every property is present and correctly populated.
3. Confirm the specific behaviors:

```bash
# verify the message is persistent (delivery_mode=2) by checking queue durability
docker compose exec rabbitmq rabbitmqctl list_queues name durable messages

# test user_id validation: publish with wrong user_id and observe the channel error
# (this should fail — do it intentionally to see the error)
```

4. Test expiration: publish a message with `expiration: "5000"` (5 seconds). Wait 10 seconds. Try to consume. The message should be gone.

5. Test user_id validation: set `user_id` to `"admin"` while connected as `"guest"`. Observe the channel/connection error.

## failure modes and tradeoffs

| scenario | what happens | mitigation |
|----------|-------------|------------|
| `expiration` passed as integer instead of string | Behavior varies by client library. Some silently convert, others error. The AMQP spec requires a string. | Always pass expiration as a string. Lint for this in code review. |
| `user_id` mismatch | Broker closes the channel with a `PRECONDITION_FAILED` error. | Only set `user_id` if you need broker-side validation. Most applications skip it. |
| `delivery_mode: 2` on a non-durable queue | Messages are written to disk by the broker but the queue itself is not durable. On broker restart the queue is gone and the messages are lost anyway. | Always pair persistent messages (`delivery_mode: 2`) with durable queues. |
| Custom headers with large values | Headers consume memory and increase message size. Very large headers slow down routing and increase network transfer time. | Keep headers small. Use them for metadata, not data. Store large payloads in the body or an external store. |
| Relying on `timestamp` for ordering | `timestamp` is set by the producer, not the broker. Clock skew between producers makes this unreliable for ordering. | Use `timestamp` for informational purposes only. For ordering, use message sequence numbers or broker-assigned delivery tags. |

> **Tip:** Always set `content_type` to `"application/json"` when publishing JSON payloads. This allows consumers to handle deserialization generically and makes messages self-describing when inspected in the management UI.

> **Caution:** `expiration` is a **string in milliseconds**, not an integer. This is one of the most common AMQP gotchas. The value `"60000"` means 60 seconds. Some client libraries accept an integer and convert it silently, but others will send it incorrectly.

> **Note:** `user_id` is **validated by the broker** and must match the authenticated username of the publishing connection. This is the only property the broker enforces. All other properties are opaque metadata passed through without validation. If you set `user_id` to a value that does not match, the broker will close the channel with a `PRECONDITION_FAILED` error.

## stretch goal

Build a **message envelope system** where every message published in your application includes a standard set of properties:

- `message_id`: UUID
- `timestamp`: current time
- `content_type`: `"application/json"`
- `app_id`: your service name
- `type`: the event type (e.g., `"order.created"`)
- `headers`: include `{"schema_version": 1, "trace_id": "<uuid>"}`

Write a publisher helper function (in any language) that enforces these properties and a consumer that validates them on receipt, rejecting any message missing required properties. Then test it by publishing a message without `message_id` and confirming the consumer rejects it.
