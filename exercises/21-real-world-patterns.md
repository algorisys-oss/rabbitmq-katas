# 21 — real world patterns

[Previous: 20 — management and observability](20-management-and-observability.md)

## objective

Apply RabbitMQ to five production-ready use cases that combine exchanges, queues, bindings, acknowledgments, dead-letter exchanges, TTL, priority, streams, and publisher confirms into end-to-end systems. Each pattern is designed to survive broker restarts and handle failures gracefully.

---

## pattern A: order processing pipeline

### problem

An e-commerce order flow needs to reliably pass through payment, inventory, shipping, and notification stages. Each step may fail independently. A failure in the shipping service must not block or lose the payment confirmation. Every failed message must be captured for manual review.

### solution design

Use a **topic exchange** so each service subscribes only to the events it cares about. Manual acknowledgments ensure no step is lost. A dead-letter exchange catches failures for manual review.

```
                              ┌──────────────────┐
                              │  orders (topic)   │
                              └──────┬───────────┘
                                     │
            ┌────────────────────────┼────────────────────────┐
            │                        │                        │
   order.created              order.paid                 order.*
            │                        │                        │
   ┌────────▼────────┐   ┌──────────▼──────────┐   ┌────────▼────────────┐
   │ payment-service  │   │ shipping-service     │   │ notification-service│
   └────────┬────────┘   └──────────┬──────────┘   └─────────────────────┘
            │ (on failure)          │ (on failure)
            ▼                       ▼
   ┌─────────────────────────────────────┐
   │  orders-dlx (fanout) → orders-failed│
   └─────────────────────────────────────┘
```

| component | type | details |
|-----------|------|---------|
| `orders` | topic exchange | routes order lifecycle events |
| `payment-service` | durable queue | binds to `order.created` |
| `inventory-service` | durable queue | binds to `order.created` |
| `shipping-service` | durable queue | binds to `order.paid` |
| `notification-service` | durable queue | binds to `order.*` (receives all order events) |
| `orders-dlx` | fanout exchange | catches all failures |
| `orders-failed` | durable queue | holds failed messages for manual review |

All queues are durable, all messages are persistent (delivery_mode=2), publisher confirms are enabled.

### getting started

#### rabbitmqctl / management walkthrough

```bash
# start the broker
docker compose up -d
docker compose exec rabbitmq rabbitmqctl await_startup

# declare exchanges
curl -u guest:guest -X PUT http://localhost:15672/api/exchanges/%2f/orders \
  -H "content-type: application/json" \
  -d '{"type": "topic", "durable": true}'

curl -u guest:guest -X PUT http://localhost:15672/api/exchanges/%2f/orders-dlx \
  -H "content-type: application/json" \
  -d '{"type": "fanout", "durable": true}'

# declare the failed-orders catch-all queue
curl -u guest:guest -X PUT http://localhost:15672/api/queues/%2f/orders-failed \
  -H "content-type: application/json" \
  -d '{"durable": true}'

curl -u guest:guest -X POST http://localhost:15672/api/bindings/%2f/e/orders-dlx/q/orders-failed \
  -H "content-type: application/json" \
  -d '{}'

# declare service queues with DLX
for queue in payment-service inventory-service shipping-service notification-service; do
  curl -u guest:guest -X PUT "http://localhost:15672/api/queues/%2f/${queue}" \
    -H "content-type: application/json" \
    -d '{"durable": true, "arguments": {"x-dead-letter-exchange": "orders-dlx"}}'
done

# bind service queues to the orders exchange
curl -u guest:guest -X POST http://localhost:15672/api/bindings/%2f/e/orders/q/payment-service \
  -H "content-type: application/json" \
  -d '{"routing_key": "order.created"}'

curl -u guest:guest -X POST http://localhost:15672/api/bindings/%2f/e/orders/q/inventory-service \
  -H "content-type: application/json" \
  -d '{"routing_key": "order.created"}'

curl -u guest:guest -X POST http://localhost:15672/api/bindings/%2f/e/orders/q/shipping-service \
  -H "content-type: application/json" \
  -d '{"routing_key": "order.paid"}'

curl -u guest:guest -X POST http://localhost:15672/api/bindings/%2f/e/orders/q/notification-service \
  -H "content-type: application/json" \
  -d '{"routing_key": "order.*"}'

# publish an order.created event
curl -u guest:guest -X POST http://localhost:15672/api/exchanges/%2f/orders/publish \
  -H "content-type: application/json" \
  -d '{
    "properties": {"delivery_mode": 2, "content_type": "application/json"},
    "routing_key": "order.created",
    "payload": "{\"order_id\": \"ORD-001\", \"customer\": \"alice\", \"total\": 99.95}",
    "payload_encoding": "string"
  }'

# verify messages landed in the correct queues
docker compose exec rabbitmq rabbitmqctl list_queues name messages consumers

# publish an order.paid event
curl -u guest:guest -X POST http://localhost:15672/api/exchanges/%2f/orders/publish \
  -H "content-type: application/json" \
  -d '{
    "properties": {"delivery_mode": 2, "content_type": "application/json"},
    "routing_key": "order.paid",
    "payload": "{\"order_id\": \"ORD-001\", \"payment_id\": \"PAY-abc\"}",
    "payload_encoding": "string"
  }'

# check queue distribution again
docker compose exec rabbitmq rabbitmqctl list_queues name messages consumers
# payment-service: 1 (order.created only)
# inventory-service: 1 (order.created only)
# shipping-service: 1 (order.paid only)
# notification-service: 2 (order.created + order.paid)
```

### live coding

#### elixir (amqp library)

```bash
cd elixir/rabbitmq-katas
iex -S mix
```

```elixir
# ── setup ──
{:ok, conn} = AMQP.Connection.open("amqp://guest:guest@localhost:5672")
{:ok, chan} = AMQP.Channel.open(conn)

# enable publisher confirms
:ok = AMQP.Confirm.select(chan)

# declare exchanges
AMQP.Exchange.declare(chan, "orders", :topic, durable: true)
AMQP.Exchange.declare(chan, "orders-dlx", :fanout, durable: true)

# declare the failed-orders catch-all queue
AMQP.Queue.declare(chan, "orders-failed", durable: true)
AMQP.Queue.bind(chan, "orders-failed", "orders-dlx")

# declare service queues with DLX
dlx_args = [{"x-dead-letter-exchange", :longstr, "orders-dlx"}]

for queue <- ~w(payment-service inventory-service shipping-service notification-service) do
  AMQP.Queue.declare(chan, queue, durable: true, arguments: dlx_args)
end

# bind service queues
AMQP.Queue.bind(chan, "payment-service", "orders", routing_key: "order.created")
AMQP.Queue.bind(chan, "inventory-service", "orders", routing_key: "order.created")
AMQP.Queue.bind(chan, "shipping-service", "orders", routing_key: "order.paid")
AMQP.Queue.bind(chan, "notification-service", "orders", routing_key: "order.*")

# ── publish order lifecycle events ──
order = Jason.encode!(%{order_id: "ORD-001", customer: "alice", total: 99.95})
AMQP.Basic.publish(chan, "orders", "order.created", order,
  persistent: true, content_type: "application/json")

# wait for publisher confirm
true = AMQP.Confirm.wait_for_confirms(chan, 5_000)
IO.puts("order.created confirmed by broker")

payment = Jason.encode!(%{order_id: "ORD-001", payment_id: "PAY-abc"})
AMQP.Basic.publish(chan, "orders", "order.paid", payment,
  persistent: true, content_type: "application/json")

true = AMQP.Confirm.wait_for_confirms(chan, 5_000)
IO.puts("order.paid confirmed by broker")

# ── payment service consumer (simulates failure) ──
{:ok, _} = AMQP.Basic.consume(chan, "payment-service", nil, no_ack: false)

defmodule PaymentService do
  def run(chan) do
    receive do
      {:basic_deliver, payload, %{delivery_tag: tag}} ->
        order = Jason.decode!(payload)
        IO.puts("[payment-service] processing order #{order["order_id"]}")

        # simulate a failure
        IO.puts("[payment-service] ERROR: payment gateway timeout, rejecting")
        AMQP.Basic.reject(chan, tag, requeue: false)

      {:basic_consume_ok, _} ->
        run(chan)
    after
      5_000 -> IO.puts("[payment-service] no more messages")
    end
  end
end

PaymentService.run(chan)

# ── notification service consumer (succeeds) ──
{:ok, _} = AMQP.Basic.consume(chan, "notification-service", nil, no_ack: false)

defmodule NotificationService do
  def run(chan) do
    receive do
      {:basic_deliver, payload, %{delivery_tag: tag, routing_key: rk}} ->
        order = Jason.decode!(payload)
        IO.puts("[notification-service] event=#{rk}, order=#{order["order_id"]}")
        AMQP.Basic.ack(chan, tag)
        run(chan)

      {:basic_consume_ok, _} ->
        run(chan)
    after
      3_000 -> IO.puts("[notification-service] no more messages")
    end
  end
end

NotificationService.run(chan)

# ── check the dead-letter queue ──
case AMQP.Basic.get(chan, "orders-failed", no_ack: false) do
  {:ok, body, %{headers: headers}} ->
    IO.puts("dead-lettered message: #{body}")
    IO.inspect(headers, label: "x-death headers")
  {:empty, _} ->
    IO.puts("no dead-lettered messages")
end

AMQP.Channel.close(chan)
AMQP.Connection.close(conn)
```

#### node.js (amqplib)

```bash
cd nodejs/rabbitmq-katas
npx tsx src/main.ts
```

```typescript
import amqplib from "amqplib";

async function orderPipeline() {
  const conn = await amqplib.connect("amqp://guest:guest@localhost:5672");
  const chan = await conn.createConfirmChannel();

  // declare exchanges
  await chan.assertExchange("orders", "topic", { durable: true });
  await chan.assertExchange("orders-dlx", "fanout", { durable: true });

  // declare failed-orders catch-all queue
  await chan.assertQueue("orders-failed", { durable: true });
  await chan.bindQueue("orders-failed", "orders-dlx", "");

  // declare service queues with DLX
  const dlxArgs = { "x-dead-letter-exchange": "orders-dlx" };
  for (const q of [
    "payment-service",
    "inventory-service",
    "shipping-service",
    "notification-service",
  ]) {
    await chan.assertQueue(q, { durable: true, arguments: dlxArgs });
  }

  // bind service queues
  await chan.bindQueue("payment-service", "orders", "order.created");
  await chan.bindQueue("inventory-service", "orders", "order.created");
  await chan.bindQueue("shipping-service", "orders", "order.paid");
  await chan.bindQueue("notification-service", "orders", "order.*");

  // publish order.created with publisher confirm
  const order = JSON.stringify({
    order_id: "ORD-001",
    customer: "alice",
    total: 99.95,
  });

  await new Promise<void>((resolve, reject) => {
    chan.publish("orders", "order.created", Buffer.from(order), {
      persistent: true,
      contentType: "application/json",
    }, (err) => (err ? reject(err) : resolve()));
  });
  console.log("order.created confirmed by broker");

  // publish order.paid
  const payment = JSON.stringify({
    order_id: "ORD-001",
    payment_id: "PAY-abc",
  });

  await new Promise<void>((resolve, reject) => {
    chan.publish("orders", "order.paid", Buffer.from(payment), {
      persistent: true,
      contentType: "application/json",
    }, (err) => (err ? reject(err) : resolve()));
  });
  console.log("order.paid confirmed by broker");

  // payment service consumer — simulate failure
  chan.prefetch(1);
  await chan.consume("payment-service", (msg) => {
    if (!msg) return;
    const data = JSON.parse(msg.content.toString());
    console.log(`[payment-service] processing order ${data.order_id}`);
    console.log("[payment-service] ERROR: payment gateway timeout, rejecting");
    chan.reject(msg, false); // requeue=false → goes to DLX
  }, { noAck: false });

  // notification service consumer — succeeds
  await chan.consume("notification-service", (msg) => {
    if (!msg) return;
    const data = JSON.parse(msg.content.toString());
    console.log(
      `[notification-service] event=${msg.fields.routingKey}, order=${data.order_id}`
    );
    chan.ack(msg);
  }, { noAck: false });

  // wait for messages to be processed, then check DLX
  await new Promise((r) => setTimeout(r, 3000));

  const failed = await chan.get("orders-failed", { noAck: false });
  if (failed) {
    console.log(`dead-lettered message: ${failed.content.toString()}`);
    console.log("x-death:", JSON.stringify(failed.properties.headers?.["x-death"], null, 2));
    chan.ack(failed);
  }

  await chan.close();
  await conn.close();
}

orderPipeline().catch(console.error);
```

#### python (pika)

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

# enable publisher confirms
chan.confirm_delivery()

# declare exchanges
chan.exchange_declare(exchange="orders", exchange_type="topic", durable=True)
chan.exchange_declare(exchange="orders-dlx", exchange_type="fanout", durable=True)

# declare failed-orders catch-all queue
chan.queue_declare(queue="orders-failed", durable=True)
chan.queue_bind(queue="orders-failed", exchange="orders-dlx")

# declare service queues with DLX
dlx_args = {"x-dead-letter-exchange": "orders-dlx"}
for queue in ["payment-service", "inventory-service", "shipping-service",
              "notification-service"]:
    chan.queue_declare(queue=queue, durable=True, arguments=dlx_args)

# bind service queues
chan.queue_bind(queue="payment-service", exchange="orders", routing_key="order.created")
chan.queue_bind(queue="inventory-service", exchange="orders", routing_key="order.created")
chan.queue_bind(queue="shipping-service", exchange="orders", routing_key="order.paid")
chan.queue_bind(queue="notification-service", exchange="orders", routing_key="order.*")

# publish order.created (publisher confirms raise on failure)
order = json.dumps({"order_id": "ORD-001", "customer": "alice", "total": 99.95})
chan.basic_publish(
    exchange="orders", routing_key="order.created", body=order,
    properties=pika.BasicProperties(delivery_mode=2, content_type="application/json"),
)
print("order.created confirmed by broker")

# publish order.paid
payment = json.dumps({"order_id": "ORD-001", "payment_id": "PAY-abc"})
chan.basic_publish(
    exchange="orders", routing_key="order.paid", body=payment,
    properties=pika.BasicProperties(delivery_mode=2, content_type="application/json"),
)
print("order.paid confirmed by broker")

# payment service consumer — simulate failure
def payment_handler(ch, method, properties, body):
    data = json.loads(body)
    print(f"[payment-service] processing order {data['order_id']}")
    print("[payment-service] ERROR: payment gateway timeout, rejecting")
    ch.basic_reject(delivery_tag=method.delivery_tag, requeue=False)
    ch.stop_consuming()

chan.basic_consume(queue="payment-service", on_message_callback=payment_handler,
                   auto_ack=False)
chan.start_consuming()

# notification service consumer — succeeds
msg_count = 0

def notification_handler(ch, method, properties, body):
    global msg_count
    data = json.loads(body)
    print(f"[notification-service] event={method.routing_key}, order={data['order_id']}")
    ch.basic_ack(delivery_tag=method.delivery_tag)
    msg_count += 1
    if msg_count >= 2:
        ch.stop_consuming()

chan.basic_consume(queue="notification-service",
                   on_message_callback=notification_handler, auto_ack=False)
chan.start_consuming()

# check the dead-letter queue
method, properties, body = chan.basic_get(queue="orders-failed", auto_ack=False)
if method:
    print(f"dead-lettered message: {body.decode()}")
    print(f"x-death: {properties.headers.get('x-death', [])}")
    chan.basic_ack(delivery_tag=method.delivery_tag)

conn.close()
```

### why this works

- **Decoupled services.** Each service only subscribes to the events it cares about. Adding a new service (e.g., analytics) means adding a queue and a binding — zero changes to existing producers or consumers.
- **Independent scaling.** The notification service can have 10 consumers while the payment service has 2, based on load.
- **Failure isolation.** A failing shipping service does not block payment processing. Failed messages land in the DLX for manual inspection.
- **Full durability chain.** Durable exchanges + durable queues + persistent messages + publisher confirms = messages survive broker restarts.

### when NOT to use

- **Strict ordering across all steps.** If payment must complete before inventory check which must complete before shipping, you need a saga/orchestrator pattern, not pub/sub.
- **Sub-millisecond latency.** RabbitMQ adds network + broker overhead. For ultra-low-latency pipelines, consider direct service-to-service calls.
- **Two-phase commit.** If payment and inventory must succeed or fail atomically, RabbitMQ cannot provide distributed transactions. Use a saga with compensating actions.

### failure modes

| failure | consequence | mitigation |
|---------|-------------|------------|
| consumer crashes mid-processing | message stays unacked; broker redelivers to another consumer after timeout | set `consumer_timeout` (default 30 min); keep processing idempotent |
| DLX exchange deleted | rejected messages are silently dropped | declare DLX as durable; monitor its existence with health checks |
| topic routing key typo | messages never reach the intended queue | use `rabbitmqctl list_bindings` to verify bindings after deployment |
| publisher confirm timeout | publisher does not know if message was persisted | retry the publish with an idempotency key in the message body |
| orders-failed queue grows indefinitely | disk fills up | set `x-max-length` on the queue and alert when depth exceeds threshold |

---

## pattern B: async notification service with retry

### problem

Send emails, SMS, and push notifications without blocking the main application. Failed sends (SMTP timeout, carrier rejection) should retry with exponential backoff, not be lost. After a maximum number of retries, poison messages must be quarantined so they do not clog the pipeline.

### solution design

A **work queue with priority** for urgent vs. bulk notifications. Failed messages go to a DLX, then a wait queue with TTL, then back to the main queue. Retry count is tracked via the `x-death` header.

```
                   ┌────────────────────────────────┐
                   │  notifications (durable)        │
                   │  x-max-priority: 3              │
                   │  DLX → notifications-retry      │
                   └──────────┬─────────────────────┘
                              │ (reject without requeue)
                              ▼
                   ┌────────────────────────────────┐
                   │ notifications-retry (direct)    │
                   └──────────┬─────────────────────┘
                              │
                              ▼
                   ┌────────────────────────────────┐
                   │ notifications-wait (durable)    │
                   │ x-message-ttl: 5000             │
                   │ DLX → "" (default exchange)     │
                   │ x-dead-letter-routing-key:      │
                   │   notifications                 │
                   └──────────┬─────────────────────┘
                              │ (TTL expires)
                              ▼
                   back to notifications queue
                   
  after 3 retries → notifications-poison (durable)
```

| component | type | details |
|-----------|------|---------|
| `notifications` | durable queue | x-max-priority: 3, DLX: `notifications-retry` |
| `notifications-retry` | direct exchange | routes rejected messages to wait queue |
| `notifications-wait` | durable queue | x-message-ttl: 5000, DLX: default exchange, x-dead-letter-routing-key: `notifications` |
| `notifications-poison` | durable queue | holds messages that failed 3+ times |

Priority levels: 3 = urgent (password reset), 2 = normal (order confirmation), 1 = bulk (newsletter).

### getting started

#### rabbitmqctl / management walkthrough

```bash
# declare the retry exchange
curl -u guest:guest -X PUT http://localhost:15672/api/exchanges/%2f/notifications-retry \
  -H "content-type: application/json" \
  -d '{"type": "direct", "durable": true}'

# declare the wait queue (TTL 5s, dead-letters back to notifications)
curl -u guest:guest -X PUT http://localhost:15672/api/queues/%2f/notifications-wait \
  -H "content-type: application/json" \
  -d '{
    "durable": true,
    "arguments": {
      "x-message-ttl": 5000,
      "x-dead-letter-exchange": "",
      "x-dead-letter-routing-key": "notifications"
    }
  }'

curl -u guest:guest -X POST \
  http://localhost:15672/api/bindings/%2f/e/notifications-retry/q/notifications-wait \
  -H "content-type: application/json" \
  -d '{"routing_key": "notifications"}'

# declare the main notifications queue with priority and DLX
curl -u guest:guest -X PUT http://localhost:15672/api/queues/%2f/notifications \
  -H "content-type: application/json" \
  -d '{
    "durable": true,
    "arguments": {
      "x-max-priority": 3,
      "x-dead-letter-exchange": "notifications-retry",
      "x-dead-letter-routing-key": "notifications"
    }
  }'

# declare the poison queue
curl -u guest:guest -X PUT http://localhost:15672/api/queues/%2f/notifications-poison \
  -H "content-type: application/json" \
  -d '{"durable": true}'

# publish a high-priority notification
curl -u guest:guest -X POST http://localhost:15672/api/exchanges/%2f/amq.default/publish \
  -H "content-type: application/json" \
  -d '{
    "properties": {"delivery_mode": 2, "priority": 3, "content_type": "application/json"},
    "routing_key": "notifications",
    "payload": "{\"type\": \"password_reset\", \"to\": \"alice@example.com\"}",
    "payload_encoding": "string"
  }'

# publish a low-priority notification
curl -u guest:guest -X POST http://localhost:15672/api/exchanges/%2f/amq.default/publish \
  -H "content-type: application/json" \
  -d '{
    "properties": {"delivery_mode": 2, "priority": 1, "content_type": "application/json"},
    "routing_key": "notifications",
    "payload": "{\"type\": \"newsletter\", \"to\": \"bob@example.com\"}",
    "payload_encoding": "string"
  }'

# verify priority ordering
docker compose exec rabbitmq rabbitmqctl list_queues name messages consumers
```

### live coding

#### elixir (amqp library)

```bash
cd elixir/rabbitmq-katas
iex -S mix
```

```elixir
{:ok, conn} = AMQP.Connection.open("amqp://guest:guest@localhost:5672")
{:ok, chan} = AMQP.Channel.open(conn)

# declare retry exchange
AMQP.Exchange.declare(chan, "notifications-retry", :direct, durable: true)

# declare wait queue (5s TTL, dead-letters back to notifications)
AMQP.Queue.declare(chan, "notifications-wait", durable: true,
  arguments: [
    {"x-message-ttl", :signedint, 5_000},
    {"x-dead-letter-exchange", :longstr, ""},
    {"x-dead-letter-routing-key", :longstr, "notifications"}
  ]
)
AMQP.Queue.bind(chan, "notifications-wait", "notifications-retry",
  routing_key: "notifications")

# declare main queue with priority and DLX
AMQP.Queue.declare(chan, "notifications", durable: true,
  arguments: [
    {"x-max-priority", :signedint, 3},
    {"x-dead-letter-exchange", :longstr, "notifications-retry"},
    {"x-dead-letter-routing-key", :longstr, "notifications"}
  ]
)

# declare poison queue
AMQP.Queue.declare(chan, "notifications-poison", durable: true)

# publish notifications at different priorities
notifications = [
  {3, %{type: "password_reset", to: "alice@example.com"}},
  {2, %{type: "order_confirmation", to: "bob@example.com"}},
  {1, %{type: "newsletter", to: "charlie@example.com"}},
]

for {priority, payload} <- notifications do
  AMQP.Basic.publish(chan, "", "notifications", Jason.encode!(payload),
    persistent: true, content_type: "application/json", priority: priority)
  IO.puts("published priority=#{priority}: #{payload.type}")
end

# consume with retry logic
max_retries = 3
AMQP.Basic.qos(chan, prefetch_count: 1)
{:ok, _} = AMQP.Basic.consume(chan, "notifications", nil, no_ack: false)

defmodule NotificationWorker do
  def run(chan, max_retries) do
    receive do
      {:basic_deliver, payload, %{delivery_tag: tag, headers: headers}} ->
        notification = Jason.decode!(payload)
        retry_count = get_retry_count(headers, "notifications")
        IO.puts("processing: #{notification["type"]} to #{notification["to"]} " <>
                "(retry #{retry_count}/#{max_retries})")

        # simulate failure for newsletter type
        if notification["type"] == "newsletter" do
          if retry_count >= max_retries do
            IO.puts("  -> max retries reached, routing to poison queue")
            AMQP.Basic.ack(chan, tag)
            AMQP.Basic.publish(chan, "", "notifications-poison", payload,
              persistent: true)
          else
            IO.puts("  -> SMTP timeout, rejecting for retry")
            AMQP.Basic.reject(chan, tag, requeue: false)
          end
        else
          IO.puts("  -> sent successfully")
          AMQP.Basic.ack(chan, tag)
        end
        run(chan, max_retries)

      {:basic_consume_ok, _} ->
        run(chan, max_retries)
    after
      20_000 -> IO.puts("done waiting")
    end
  end

  defp get_retry_count(nil, _queue), do: 0
  defp get_retry_count(:undefined, _queue), do: 0
  defp get_retry_count(headers, queue) do
    case List.keyfind(headers, "x-death", 0) do
      {"x-death", :array, deaths} ->
        Enum.reduce(deaths, 0, fn {:table, fields}, acc ->
          case {List.keyfind(fields, "queue", 0), List.keyfind(fields, "count", 0)} do
            {{"queue", :longstr, ^queue}, {"count", :signedint, count}} -> acc + count
            _ -> acc
          end
        end)
      _ -> 0
    end
  end
end

NotificationWorker.run(chan, max_retries)

AMQP.Channel.close(chan)
AMQP.Connection.close(conn)
```

#### node.js (amqplib)

```bash
cd nodejs/rabbitmq-katas
npx tsx src/main.ts
```

```typescript
import amqplib from "amqplib";

async function notificationService() {
  const conn = await amqplib.connect("amqp://guest:guest@localhost:5672");
  const chan = await conn.createChannel();
  const MAX_RETRIES = 3;

  // declare retry exchange
  await chan.assertExchange("notifications-retry", "direct", { durable: true });

  // declare wait queue (5s TTL, dead-letters back to notifications)
  await chan.assertQueue("notifications-wait", {
    durable: true,
    arguments: {
      "x-message-ttl": 5000,
      "x-dead-letter-exchange": "",
      "x-dead-letter-routing-key": "notifications",
    },
  });
  await chan.bindQueue(
    "notifications-wait",
    "notifications-retry",
    "notifications"
  );

  // declare main queue with priority and DLX
  await chan.assertQueue("notifications", {
    durable: true,
    arguments: {
      "x-max-priority": 3,
      "x-dead-letter-exchange": "notifications-retry",
      "x-dead-letter-routing-key": "notifications",
    },
  });

  // declare poison queue
  await chan.assertQueue("notifications-poison", { durable: true });

  // publish notifications at different priorities
  const notifications = [
    { priority: 3, payload: { type: "password_reset", to: "alice@example.com" } },
    { priority: 2, payload: { type: "order_confirmation", to: "bob@example.com" } },
    { priority: 1, payload: { type: "newsletter", to: "charlie@example.com" } },
  ];

  for (const { priority, payload } of notifications) {
    chan.sendToQueue("notifications", Buffer.from(JSON.stringify(payload)), {
      persistent: true,
      contentType: "application/json",
      priority,
    });
    console.log(`published priority=${priority}: ${payload.type}`);
  }

  // consume with retry logic
  chan.prefetch(1);

  function getRetryCount(msg: amqplib.ConsumeMessage): number {
    const xDeath = msg.properties.headers?.["x-death"] ?? [];
    return xDeath
      .filter((d: any) => d.queue === "notifications")
      .reduce((sum: number, d: any) => sum + (d.count ?? 0), 0);
  }

  await chan.consume("notifications", (msg) => {
    if (!msg) return;
    const notification = JSON.parse(msg.content.toString());
    const retryCount = getRetryCount(msg);
    console.log(
      `processing: ${notification.type} to ${notification.to} ` +
      `(retry ${retryCount}/${MAX_RETRIES})`
    );

    // simulate failure for newsletter type
    if (notification.type === "newsletter") {
      if (retryCount >= MAX_RETRIES) {
        console.log("  -> max retries reached, routing to poison queue");
        chan.ack(msg);
        chan.sendToQueue(
          "notifications-poison",
          msg.content,
          { persistent: true }
        );
      } else {
        console.log("  -> SMTP timeout, rejecting for retry");
        chan.reject(msg, false);
      }
    } else {
      console.log("  -> sent successfully");
      chan.ack(msg);
    }
  }, { noAck: false });

  // let retries play out
  setTimeout(async () => {
    console.log("\nchecking poison queue...");
    const poison = await chan.get("notifications-poison", { noAck: false });
    if (poison) {
      console.log(`poisoned message: ${poison.content.toString()}`);
      chan.ack(poison);
    }
    await chan.close();
    await conn.close();
  }, 25000);
}

notificationService().catch(console.error);
```

#### python (pika)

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
MAX_RETRIES = 3

# declare retry exchange
chan.exchange_declare(exchange="notifications-retry", exchange_type="direct",
                     durable=True)

# declare wait queue (5s TTL, dead-letters back to notifications)
chan.queue_declare(queue="notifications-wait", durable=True, arguments={
    "x-message-ttl": 5000,
    "x-dead-letter-exchange": "",
    "x-dead-letter-routing-key": "notifications",
})
chan.queue_bind(queue="notifications-wait", exchange="notifications-retry",
               routing_key="notifications")

# declare main queue with priority and DLX
chan.queue_declare(queue="notifications", durable=True, arguments={
    "x-max-priority": 3,
    "x-dead-letter-exchange": "notifications-retry",
    "x-dead-letter-routing-key": "notifications",
})

# declare poison queue
chan.queue_declare(queue="notifications-poison", durable=True)

# publish notifications at different priorities
notifications = [
    (3, {"type": "password_reset", "to": "alice@example.com"}),
    (2, {"type": "order_confirmation", "to": "bob@example.com"}),
    (1, {"type": "newsletter", "to": "charlie@example.com"}),
]

for priority, payload in notifications:
    chan.basic_publish(
        exchange="", routing_key="notifications",
        body=json.dumps(payload),
        properties=pika.BasicProperties(
            delivery_mode=2, content_type="application/json", priority=priority,
        ),
    )
    print(f"published priority={priority}: {payload['type']}")

# consume with retry logic
chan.basic_qos(prefetch_count=1)


def get_retry_count(properties, queue_name):
    x_death = (properties.headers or {}).get("x-death", [])
    return sum(d.get("count", 0) for d in x_death if d.get("queue") == queue_name)


def on_notification(ch, method, properties, body):
    notification = json.loads(body)
    retry_count = get_retry_count(properties, "notifications")
    print(f"processing: {notification['type']} to {notification['to']} "
          f"(retry {retry_count}/{MAX_RETRIES})")

    # simulate failure for newsletter type
    if notification["type"] == "newsletter":
        if retry_count >= MAX_RETRIES:
            print("  -> max retries reached, routing to poison queue")
            ch.basic_ack(delivery_tag=method.delivery_tag)
            ch.basic_publish(
                exchange="", routing_key="notifications-poison",
                body=body, properties=pika.BasicProperties(delivery_mode=2),
            )
        else:
            print("  -> SMTP timeout, rejecting for retry")
            ch.basic_reject(delivery_tag=method.delivery_tag, requeue=False)
    else:
        print("  -> sent successfully")
        ch.basic_ack(delivery_tag=method.delivery_tag)


chan.basic_consume(queue="notifications", on_message_callback=on_notification,
                   auto_ack=False)
print("waiting for retries (this will take ~15-20 seconds)...")

# consume until the newsletter message is poisoned
# use a timeout to stop consuming
conn.call_later(25, chan.stop_consuming)
chan.start_consuming()

# check poison queue
method, properties, body = chan.basic_get(queue="notifications-poison", auto_ack=False)
if method:
    print(f"poisoned message: {body.decode()}")
    chan.basic_ack(delivery_tag=method.delivery_tag)

conn.close()
```

### why this works

- **Main application never blocks.** Publishing a notification is a fast, non-blocking operation. Delivery retries happen asynchronously.
- **Automatic retry with backoff.** The wait queue TTL provides a delay between retries. The `x-death` header tracks retry count without external state.
- **Poison messages are quarantined.** After N retries, permanently failing messages go to the poison queue instead of looping forever. An operator can inspect and manually retry or discard them.
- **Priority ordering.** A password reset (priority 3) is delivered before a newsletter (priority 1) even if the newsletter was published first.

### when NOT to use

- **Strict delivery order matters.** Priority reorders messages. If you need FIFO delivery, do not use priority queues.
- **Guaranteed delivery time.** Retries introduce unpredictable delays. If a notification must arrive within 5 seconds, this pattern cannot guarantee that.
- **High-throughput bulk sends.** Priority queues add overhead per message. For millions of newsletters, use a separate non-priority queue.

### failure modes

| failure | consequence | mitigation |
|---------|-------------|------------|
| wait queue TTL too short | retries happen too fast, overwhelming the downstream service | increase TTL or use multiple wait queues with escalating TTLs |
| poison queue fills up | disk space consumed by unprocessable messages | set `x-max-length` and alert on depth; build a tool to review and replay |
| consumer crashes after ack but before sending | notification is lost from queue but never sent | use outbox pattern: write to DB first, then publish |
| priority inversion under load | low-priority messages starve when high-priority messages keep arriving | use separate queues for priority tiers with weighted consumers |
| x-death header grows large | each retry adds to the header, increasing message size | limit retries to a small number (3-5) |

---

## pattern C: image processing pipeline

### problem

Users upload images that need resizing into multiple formats (thumbnail, medium, large). Processing is CPU-intensive and should be distributed across workers. The application needs to know when processing is complete for a given image.

### solution design

**Work queues** with `prefetch_count=1` for fair dispatch across competing consumers. Each job is processed by exactly one worker. Workers report completion via a **reply-to** queue using correlation IDs.

```
  Publisher                          Workers (competing consumers)
  ┌──────────┐                       ┌──────────┐
  │ upload   │──── image-jobs ──────▶│ worker-1 │──┐
  │ service  │     (prefetch=1)      └──────────┘  │
  └────┬─────┘                       ┌──────────┐  │
       │                             │ worker-2 │──┤── reply-to queue
       │◀────── results ────────────▶└──────────┘  │   (correlation_id)
       │         (exclusive)         ┌──────────┐  │
       │                             │ worker-3 │──┘
       │                             └──────────┘
```

| component | type | details |
|-----------|------|---------|
| `image-jobs` | durable queue | prefetch_count=1 per consumer |
| reply queue | exclusive, auto-delete | per-publisher, named by publisher |
| message body | JSON | `{ "image_id": "...", "sizes": ["thumb", "medium", "large"] }` |
| completion message | JSON | `{ "image_id": "...", "status": "done", "urls": {...} }` |

### getting started

#### rabbitmqctl / management walkthrough

```bash
# declare the jobs queue
curl -u guest:guest -X PUT http://localhost:15672/api/queues/%2f/image-jobs \
  -H "content-type: application/json" \
  -d '{"durable": true}'

# publish 10 image processing jobs
for i in $(seq 1 10); do
  curl -u guest:guest -X POST http://localhost:15672/api/exchanges/%2f/amq.default/publish \
    -H "content-type: application/json" \
    -d "{
      \"properties\": {
        \"delivery_mode\": 2,
        \"content_type\": \"application/json\",
        \"correlation_id\": \"img-${i}\",
        \"reply_to\": \"results-queue\"
      },
      \"routing_key\": \"image-jobs\",
      \"payload\": \"{\\\"image_id\\\": \\\"img-${i}\\\", \\\"sizes\\\": [\\\"thumb\\\", \\\"medium\\\", \\\"large\\\"]}\",
      \"payload_encoding\": \"string\"
    }"
done

# check the queue
docker compose exec rabbitmq rabbitmqctl list_queues name messages consumers

# after starting workers, watch fair distribution
docker compose exec rabbitmq rabbitmqctl list_consumers queue_name channel_pid \
  consumer_tag ack_required prefetch_count
```

### live coding

#### elixir (amqp library)

```bash
cd elixir/rabbitmq-katas
iex -S mix
```

**Job publisher + result collector:**

```elixir
{:ok, conn} = AMQP.Connection.open("amqp://guest:guest@localhost:5672")
{:ok, chan} = AMQP.Channel.open(conn)

# declare the jobs queue
AMQP.Queue.declare(chan, "image-jobs", durable: true)

# declare an exclusive reply queue for this publisher
{:ok, %{queue: reply_queue}} = AMQP.Queue.declare(chan, "", exclusive: true, auto_delete: true)
IO.puts("reply queue: #{reply_queue}")

# publish 10 image jobs
for i <- 1..10 do
  job = Jason.encode!(%{image_id: "img-#{i}", sizes: ["thumb", "medium", "large"]})
  AMQP.Basic.publish(chan, "", "image-jobs", job,
    persistent: true,
    content_type: "application/json",
    correlation_id: "img-#{i}",
    reply_to: reply_queue
  )
  IO.puts("published job img-#{i}")
end

# collect results
{:ok, _} = AMQP.Basic.consume(chan, reply_queue, nil, no_ack: true)

defmodule ResultCollector do
  def run(expected, collected \\ 0) do
    if collected >= expected do
      IO.puts("all #{expected} results collected")
    else
      receive do
        {:basic_deliver, payload, %{correlation_id: cid}} ->
          result = Jason.decode!(payload)
          IO.puts("result for #{cid}: #{result["status"]}")
          run(expected, collected + 1)

        {:basic_consume_ok, _} ->
          run(expected, collected)
      after
        30_000 -> IO.puts("timeout — collected #{collected}/#{expected}")
      end
    end
  end
end

# start this in a separate process or after starting workers
# ResultCollector.run(10)
IO.puts("waiting for worker results... (start workers in another terminal)")
ResultCollector.run(10)

AMQP.Channel.close(chan)
AMQP.Connection.close(conn)
```

**Worker (run in a separate terminal, start multiple instances):**

```elixir
{:ok, conn} = AMQP.Connection.open("amqp://guest:guest@localhost:5672")
{:ok, chan} = AMQP.Channel.open(conn)

AMQP.Queue.declare(chan, "image-jobs", durable: true)
AMQP.Basic.qos(chan, prefetch_count: 1)
{:ok, _} = AMQP.Basic.consume(chan, "image-jobs", nil, no_ack: false)

worker_id = :rand.uniform(10_000)
IO.puts("worker-#{worker_id} started, waiting for jobs...")

defmodule ImageWorker do
  def run(chan, worker_id) do
    receive do
      {:basic_deliver, payload, %{delivery_tag: tag, reply_to: reply_to,
                                   correlation_id: cid}} ->
        job = Jason.decode!(payload)
        IO.puts("[worker-#{worker_id}] processing #{job["image_id"]} " <>
                "(#{length(job["sizes"])} sizes)")

        # simulate CPU-intensive work
        Process.sleep(1_000 + :rand.uniform(2_000))

        # send result back
        result = Jason.encode!(%{
          image_id: job["image_id"],
          status: "done",
          worker: worker_id,
          urls: %{
            thumb: "/images/#{job["image_id"]}_thumb.jpg",
            medium: "/images/#{job["image_id"]}_medium.jpg",
            large: "/images/#{job["image_id"]}_large.jpg"
          }
        })

        if reply_to do
          AMQP.Basic.publish(chan, "", reply_to, result,
            correlation_id: cid, content_type: "application/json")
        end

        AMQP.Basic.ack(chan, tag)
        IO.puts("[worker-#{worker_id}] completed #{job["image_id"]}")
        run(chan, worker_id)

      {:basic_consume_ok, _} ->
        run(chan, worker_id)
    after
      30_000 -> IO.puts("[worker-#{worker_id}] idle timeout")
    end
  end
end

ImageWorker.run(chan, worker_id)

AMQP.Channel.close(chan)
AMQP.Connection.close(conn)
```

#### node.js (amqplib)

```bash
cd nodejs/rabbitmq-katas
npx tsx src/main.ts
```

**Job publisher + result collector:**

```typescript
import amqplib from "amqplib";

async function publisher() {
  const conn = await amqplib.connect("amqp://guest:guest@localhost:5672");
  const chan = await conn.createChannel();

  await chan.assertQueue("image-jobs", { durable: true });

  // create an exclusive reply queue
  const { queue: replyQueue } = await chan.assertQueue("", {
    exclusive: true,
    autoDelete: true,
  });
  console.log(`reply queue: ${replyQueue}`);

  // publish 10 image jobs
  for (let i = 1; i <= 10; i++) {
    const job = JSON.stringify({
      image_id: `img-${i}`,
      sizes: ["thumb", "medium", "large"],
    });
    chan.sendToQueue("image-jobs", Buffer.from(job), {
      persistent: true,
      contentType: "application/json",
      correlationId: `img-${i}`,
      replyTo: replyQueue,
    });
    console.log(`published job img-${i}`);
  }

  // collect results
  let collected = 0;
  const expected = 10;

  await chan.consume(replyQueue, (msg) => {
    if (!msg) return;
    const result = JSON.parse(msg.content.toString());
    console.log(
      `result for ${msg.properties.correlationId}: ${result.status} ` +
      `(worker ${result.worker})`
    );
    collected++;
    if (collected >= expected) {
      console.log(`all ${expected} results collected`);
      setTimeout(async () => {
        await chan.close();
        await conn.close();
      }, 1000);
    }
  }, { noAck: true });

  console.log("waiting for worker results... (start workers in another terminal)");

  // timeout after 60 seconds
  setTimeout(async () => {
    if (collected < expected) {
      console.log(`timeout — collected ${collected}/${expected}`);
      await chan.close();
      await conn.close();
    }
  }, 60000);
}

publisher().catch(console.error);
```

**Worker (run in a separate terminal, start multiple instances):**

```typescript
import amqplib from "amqplib";

async function worker() {
  const conn = await amqplib.connect("amqp://guest:guest@localhost:5672");
  const chan = await conn.createChannel();

  await chan.assertQueue("image-jobs", { durable: true });
  chan.prefetch(1); // fair dispatch — one job at a time

  const workerId = Math.floor(Math.random() * 10000);
  console.log(`worker-${workerId} started, waiting for jobs...`);

  await chan.consume("image-jobs", async (msg) => {
    if (!msg) return;
    const job = JSON.parse(msg.content.toString());
    console.log(
      `[worker-${workerId}] processing ${job.image_id} (${job.sizes.length} sizes)`
    );

    // simulate CPU-intensive work
    await new Promise((r) => setTimeout(r, 1000 + Math.random() * 2000));

    // send result back via reply-to
    const result = JSON.stringify({
      image_id: job.image_id,
      status: "done",
      worker: workerId,
      urls: {
        thumb: `/images/${job.image_id}_thumb.jpg`,
        medium: `/images/${job.image_id}_medium.jpg`,
        large: `/images/${job.image_id}_large.jpg`,
      },
    });

    if (msg.properties.replyTo) {
      chan.sendToQueue(msg.properties.replyTo, Buffer.from(result), {
        correlationId: msg.properties.correlationId,
        contentType: "application/json",
      });
    }

    chan.ack(msg);
    console.log(`[worker-${workerId}] completed ${job.image_id}`);
  }, { noAck: false });
}

worker().catch(console.error);
```

#### python (pika)

```bash
cd python/rabbitmq-katas
source .venv/bin/activate
python3 src/main.py
```

**Job publisher + result collector:**

```python
import pika
import json
import uuid

conn = pika.BlockingConnection(
    pika.ConnectionParameters("localhost", 5672, "/",
        pika.PlainCredentials("guest", "guest"))
)
chan = conn.channel()

chan.queue_declare(queue="image-jobs", durable=True)

# create an exclusive reply queue
result = chan.queue_declare(queue="", exclusive=True, auto_delete=True)
reply_queue = result.method.queue
print(f"reply queue: {reply_queue}")

# publish 10 image jobs
for i in range(1, 11):
    job = json.dumps({"image_id": f"img-{i}", "sizes": ["thumb", "medium", "large"]})
    chan.basic_publish(
        exchange="", routing_key="image-jobs", body=job,
        properties=pika.BasicProperties(
            delivery_mode=2, content_type="application/json",
            correlation_id=f"img-{i}", reply_to=reply_queue,
        ),
    )
    print(f"published job img-{i}")

# collect results
collected = 0
expected = 10


def on_result(ch, method, properties, body):
    global collected
    result_data = json.loads(body)
    print(f"result for {properties.correlation_id}: {result_data['status']} "
          f"(worker {result_data['worker']})")
    collected += 1
    if collected >= expected:
        print(f"all {expected} results collected")
        ch.stop_consuming()


chan.basic_consume(queue=reply_queue, on_message_callback=on_result, auto_ack=True)
print("waiting for worker results... (start workers in another terminal)")

# timeout after 60 seconds
conn.call_later(60, chan.stop_consuming)
chan.start_consuming()

if collected < expected:
    print(f"timeout - collected {collected}/{expected}")

conn.close()
```

**Worker (run in a separate terminal, start multiple instances):**

```python
import pika
import json
import random
import time

conn = pika.BlockingConnection(
    pika.ConnectionParameters("localhost", 5672, "/",
        pika.PlainCredentials("guest", "guest"))
)
chan = conn.channel()

chan.queue_declare(queue="image-jobs", durable=True)
chan.basic_qos(prefetch_count=1)  # fair dispatch

worker_id = random.randint(1, 10000)
print(f"worker-{worker_id} started, waiting for jobs...")


def on_job(ch, method, properties, body):
    job = json.loads(body)
    print(f"[worker-{worker_id}] processing {job['image_id']} "
          f"({len(job['sizes'])} sizes)")

    # simulate CPU-intensive work
    time.sleep(1 + random.random() * 2)

    # send result back via reply-to
    result = json.dumps({
        "image_id": job["image_id"],
        "status": "done",
        "worker": worker_id,
        "urls": {
            "thumb": f"/images/{job['image_id']}_thumb.jpg",
            "medium": f"/images/{job['image_id']}_medium.jpg",
            "large": f"/images/{job['image_id']}_large.jpg",
        },
    })

    if properties.reply_to:
        ch.basic_publish(
            exchange="", routing_key=properties.reply_to, body=result,
            properties=pika.BasicProperties(
                correlation_id=properties.correlation_id,
                content_type="application/json",
            ),
        )

    ch.basic_ack(delivery_tag=method.delivery_tag)
    print(f"[worker-{worker_id}] completed {job['image_id']}")


chan.basic_consume(queue="image-jobs", on_message_callback=on_job, auto_ack=False)
chan.start_consuming()
```

### why this works

- **Fair dispatch.** `prefetch_count=1` ensures a slow worker does not accumulate a backlog while other workers sit idle. Each worker gets one job at a time.
- **Horizontal scaling.** Start more worker processes to increase throughput. No code changes required — just more consumers.
- **Result tracking.** The reply-to + correlation_id pattern lets the publisher track results per job without polling a database.
- **Durability.** Persistent messages + durable queue = jobs survive broker restarts. Unacked jobs are redelivered.

### when NOT to use

- **Processing order matters.** Competing consumers provide no ordering guarantee. If image B depends on image A being processed first, use a single consumer or a different coordination mechanism.
- **Real-time streaming.** If users expect to see resize progress in real time, use WebSockets or server-sent events alongside the queue, not as a replacement.
- **Very short tasks (<10ms).** The overhead of queue round-trips exceeds the processing time. Use direct function calls instead.

### failure modes

| failure | consequence | mitigation |
|---------|-------------|------------|
| worker crashes mid-processing | message is redelivered to another worker (after consumer_timeout) | make processing idempotent; check for existing output before reprocessing |
| reply-to queue no longer exists | result message is lost (unroutable) | use a mandatory flag with a return listener, or use an alternate exchange |
| publisher disconnects before collecting all results | exclusive reply queue is deleted, pending results are lost | use a named durable queue instead of exclusive; accept missing results |
| one image takes 10 minutes | that worker is blocked; other jobs flow to other workers | set a processing timeout; reject the job after a threshold |
| duplicate processing after redelivery | same image resized twice | use idempotency: check if output files already exist before processing |

---

## pattern D: audit log collector

### problem

Every action in the system needs to be logged to multiple destinations: a database for queries, a search index for full-text search, and a compliance archive for regulatory replay. Producers must not be coupled to consumers — adding a new log destination should require zero changes to existing code.

### solution design

A **fanout exchange** broadcasts every audit event to all bound queues. Each destination has its own queue and consumer. The compliance archive uses a **stream** (`x-queue-type: stream`) to enable replay from any point in time.

```
  Producers                        Fanout Exchange              Consumers
  ┌──────────┐                     ┌───────────┐
  │ API svc  │────publish────────▶│   audit    │──────▶ audit-db (classic)
  │ Auth svc │────publish────────▶│ (fanout)   │──────▶ audit-search (classic)
  │ Admin svc│────publish────────▶│            │──────▶ audit-compliance (stream)
  └──────────┘                     └───────────┘
```

| component | type | details |
|-----------|------|---------|
| `audit` | fanout exchange | durable, broadcasts to all bound queues |
| `audit-db` | classic durable queue | consumed by database writer |
| `audit-search` | classic durable queue | consumed by search indexer |
| `audit-compliance` | stream | x-max-age: 365d, supports offset-based replay |

### getting started

#### rabbitmqctl / management walkthrough

```bash
# declare the fanout exchange
curl -u guest:guest -X PUT http://localhost:15672/api/exchanges/%2f/audit \
  -H "content-type: application/json" \
  -d '{"type": "fanout", "durable": true}'

# declare classic queues for DB and search
curl -u guest:guest -X PUT http://localhost:15672/api/queues/%2f/audit-db \
  -H "content-type: application/json" \
  -d '{"durable": true}'

curl -u guest:guest -X PUT http://localhost:15672/api/queues/%2f/audit-search \
  -H "content-type: application/json" \
  -d '{"durable": true}'

# declare the compliance stream
curl -u guest:guest -X PUT http://localhost:15672/api/queues/%2f/audit-compliance \
  -H "content-type: application/json" \
  -d '{
    "durable": true,
    "arguments": {
      "x-queue-type": "stream",
      "x-max-age": "365D"
    }
  }'

# bind all queues to the fanout exchange
for queue in audit-db audit-search audit-compliance; do
  curl -u guest:guest -X POST "http://localhost:15672/api/bindings/%2f/e/audit/q/${queue}" \
    -H "content-type: application/json" \
    -d '{}'
done

# publish an audit event
curl -u guest:guest -X POST http://localhost:15672/api/exchanges/%2f/audit/publish \
  -H "content-type: application/json" \
  -d '{
    "properties": {"delivery_mode": 2, "content_type": "application/json"},
    "routing_key": "",
    "payload": "{\"action\": \"user.login\", \"user_id\": \"u-42\", \"ip\": \"10.0.0.1\", \"timestamp\": \"2026-04-09T14:30:00Z\"}",
    "payload_encoding": "string"
  }'

# verify all 3 queues received the event
docker compose exec rabbitmq rabbitmqctl list_queues name type messages consumers

# check stream details
curl -s -u guest:guest http://localhost:15672/api/queues/%2f/audit-compliance \
  | python3 -m json.tool
```

### live coding

#### elixir (amqp library)

```bash
cd elixir/rabbitmq-katas
iex -S mix
```

**Publisher (shared across all services):**

```elixir
{:ok, conn} = AMQP.Connection.open("amqp://guest:guest@localhost:5672")
{:ok, chan} = AMQP.Channel.open(conn)

# declare infrastructure
AMQP.Exchange.declare(chan, "audit", :fanout, durable: true)
AMQP.Queue.declare(chan, "audit-db", durable: true)
AMQP.Queue.declare(chan, "audit-search", durable: true)
AMQP.Queue.declare(chan, "audit-compliance", durable: true,
  arguments: [
    {"x-queue-type", :longstr, "stream"},
    {"x-max-age", :longstr, "365D"}
  ]
)

AMQP.Queue.bind(chan, "audit-db", "audit")
AMQP.Queue.bind(chan, "audit-search", "audit")
AMQP.Queue.bind(chan, "audit-compliance", "audit")

# publish audit events
events = [
  %{action: "user.login", user_id: "u-42", ip: "10.0.0.1"},
  %{action: "order.created", user_id: "u-42", order_id: "ORD-001"},
  %{action: "admin.user_disabled", admin_id: "a-1", target_user: "u-99"},
  %{action: "payment.refund", user_id: "u-42", amount: 29.99},
]

for event <- events do
  payload = event
    |> Map.put(:timestamp, DateTime.utc_now() |> DateTime.to_iso8601())
    |> Jason.encode!()
  AMQP.Basic.publish(chan, "audit", "", payload,
    persistent: true, content_type: "application/json")
  IO.puts("published: #{event.action}")
end

IO.puts("published #{length(events)} audit events to all 3 destinations")
```

**DB consumer:**

```elixir
# consume from audit-db
{:ok, _} = AMQP.Basic.consume(chan, "audit-db", nil, no_ack: false)

defmodule DbWriter do
  def run(chan) do
    receive do
      {:basic_deliver, payload, %{delivery_tag: tag}} ->
        event = Jason.decode!(payload)
        IO.puts("[db-writer] INSERT INTO audit_log: #{event["action"]} " <>
                "by #{event["user_id"] || event["admin_id"]}")
        AMQP.Basic.ack(chan, tag)
        run(chan)
      {:basic_consume_ok, _} ->
        run(chan)
    after
      5_000 -> IO.puts("[db-writer] idle")
    end
  end
end

DbWriter.run(chan)
```

**Search indexer consumer:**

```elixir
# consume from audit-search
{:ok, _} = AMQP.Basic.consume(chan, "audit-search", nil, no_ack: false)

defmodule SearchIndexer do
  def run(chan) do
    receive do
      {:basic_deliver, payload, %{delivery_tag: tag}} ->
        event = Jason.decode!(payload)
        IO.puts("[search-indexer] indexing document: #{event["action"]}")
        AMQP.Basic.ack(chan, tag)
        run(chan)
      {:basic_consume_ok, _} ->
        run(chan)
    after
      5_000 -> IO.puts("[search-indexer] idle")
    end
  end
end

SearchIndexer.run(chan)
```

**Compliance stream consumer (with offset):**

```elixir
# consume from the stream with offset
# streams require QoS to be set
AMQP.Basic.qos(chan, prefetch_count: 10)

# consume from the beginning of the stream
{:ok, _} = AMQP.Basic.consume(chan, "audit-compliance", nil,
  no_ack: false,
  arguments: [{"x-stream-offset", :longstr, "first"}]
)

defmodule ComplianceReader do
  def run(chan, count \\ 0) do
    receive do
      {:basic_deliver, payload, %{delivery_tag: tag}} ->
        event = Jason.decode!(payload)
        IO.puts("[compliance] offset=#{count}: #{event["action"]} at #{event["timestamp"]}")
        AMQP.Basic.ack(chan, tag)
        run(chan, count + 1)
      {:basic_consume_ok, _} ->
        run(chan, count)
    after
      5_000 -> IO.puts("[compliance] replayed #{count} events")
    end
  end
end

ComplianceReader.run(chan)

AMQP.Channel.close(chan)
AMQP.Connection.close(conn)
```

#### node.js (amqplib)

```bash
cd nodejs/rabbitmq-katas
npx tsx src/main.ts
```

**Publisher + all 3 consumers:**

```typescript
import amqplib from "amqplib";

async function auditSystem() {
  const conn = await amqplib.connect("amqp://guest:guest@localhost:5672");
  const chan = await conn.createChannel();

  // declare infrastructure
  await chan.assertExchange("audit", "fanout", { durable: true });
  await chan.assertQueue("audit-db", { durable: true });
  await chan.assertQueue("audit-search", { durable: true });
  await chan.assertQueue("audit-compliance", {
    durable: true,
    arguments: {
      "x-queue-type": "stream",
      "x-max-age": "365D",
    },
  });

  await chan.bindQueue("audit-db", "audit", "");
  await chan.bindQueue("audit-search", "audit", "");
  await chan.bindQueue("audit-compliance", "audit", "");

  // publish audit events
  const events = [
    { action: "user.login", user_id: "u-42", ip: "10.0.0.1" },
    { action: "order.created", user_id: "u-42", order_id: "ORD-001" },
    { action: "admin.user_disabled", admin_id: "a-1", target_user: "u-99" },
    { action: "payment.refund", user_id: "u-42", amount: 29.99 },
  ];

  for (const event of events) {
    const payload = JSON.stringify({
      ...event,
      timestamp: new Date().toISOString(),
    });
    chan.publish("audit", "", Buffer.from(payload), {
      persistent: true,
      contentType: "application/json",
    });
    console.log(`published: ${event.action}`);
  }

  console.log(`published ${events.length} audit events to all 3 destinations\n`);

  // DB consumer
  chan.prefetch(1);
  await chan.consume("audit-db", (msg) => {
    if (!msg) return;
    const event = JSON.parse(msg.content.toString());
    console.log(
      `[db-writer] INSERT INTO audit_log: ${event.action} by ${event.user_id || event.admin_id}`
    );
    chan.ack(msg);
  }, { noAck: false });

  // search indexer consumer
  await chan.consume("audit-search", (msg) => {
    if (!msg) return;
    const event = JSON.parse(msg.content.toString());
    console.log(`[search-indexer] indexing document: ${event.action}`);
    chan.ack(msg);
  }, { noAck: false });

  // compliance stream consumer — read from the beginning
  // note: streams require a separate channel with QoS set
  const streamChan = await conn.createChannel();
  streamChan.prefetch(10);

  await streamChan.consume("audit-compliance", (msg) => {
    if (!msg) return;
    const event = JSON.parse(msg.content.toString());
    console.log(
      `[compliance] ${event.action} at ${event.timestamp}`
    );
    streamChan.ack(msg);
  }, {
    noAck: false,
    arguments: { "x-stream-offset": "first" },
  });

  // let everything process
  setTimeout(async () => {
    await chan.close();
    await streamChan.close();
    await conn.close();
  }, 5000);
}

auditSystem().catch(console.error);
```

#### python (pika)

```bash
cd python/rabbitmq-katas
source .venv/bin/activate
python3 src/main.py
```

**Publisher + all 3 consumers:**

```python
import pika
import json
from datetime import datetime, timezone

conn = pika.BlockingConnection(
    pika.ConnectionParameters("localhost", 5672, "/",
        pika.PlainCredentials("guest", "guest"))
)
chan = conn.channel()

# declare infrastructure
chan.exchange_declare(exchange="audit", exchange_type="fanout", durable=True)
chan.queue_declare(queue="audit-db", durable=True)
chan.queue_declare(queue="audit-search", durable=True)
chan.queue_declare(queue="audit-compliance", durable=True, arguments={
    "x-queue-type": "stream",
    "x-max-age": "365D",
})

chan.queue_bind(queue="audit-db", exchange="audit")
chan.queue_bind(queue="audit-search", exchange="audit")
chan.queue_bind(queue="audit-compliance", exchange="audit")

# publish audit events
events = [
    {"action": "user.login", "user_id": "u-42", "ip": "10.0.0.1"},
    {"action": "order.created", "user_id": "u-42", "order_id": "ORD-001"},
    {"action": "admin.user_disabled", "admin_id": "a-1", "target_user": "u-99"},
    {"action": "payment.refund", "user_id": "u-42", "amount": 29.99},
]

for event in events:
    payload = json.dumps({
        **event,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    })
    chan.basic_publish(
        exchange="audit", routing_key="", body=payload,
        properties=pika.BasicProperties(
            delivery_mode=2, content_type="application/json",
        ),
    )
    print(f"published: {event['action']}")

print(f"published {len(events)} audit events to all 3 destinations\n")

# DB consumer
def db_handler(ch, method, properties, body):
    event = json.loads(body)
    user = event.get("user_id") or event.get("admin_id")
    print(f"[db-writer] INSERT INTO audit_log: {event['action']} by {user}")
    ch.basic_ack(delivery_tag=method.delivery_tag)

chan.basic_consume(queue="audit-db", on_message_callback=db_handler, auto_ack=False)

# search indexer consumer
def search_handler(ch, method, properties, body):
    event = json.loads(body)
    print(f"[search-indexer] indexing document: {event['action']}")
    ch.basic_ack(delivery_tag=method.delivery_tag)

chan.basic_consume(queue="audit-search", on_message_callback=search_handler,
                   auto_ack=False)

# process classic queue messages first
conn.call_later(3, chan.stop_consuming)
chan.start_consuming()

# compliance stream consumer — read from the beginning
# streams require QoS
chan.basic_qos(prefetch_count=10)

event_count = 0


def compliance_handler(ch, method, properties, body):
    global event_count
    event = json.loads(body)
    print(f"[compliance] {event['action']} at {event['timestamp']}")
    ch.basic_ack(delivery_tag=method.delivery_tag)
    event_count += 1


chan.basic_consume(
    queue="audit-compliance", on_message_callback=compliance_handler,
    auto_ack=False,
    arguments={"x-stream-offset": "first"},
)

conn.call_later(5, chan.stop_consuming)
chan.start_consuming()

print(f"\n[compliance] replayed {event_count} events from stream")

conn.close()
```

### why this works

- **Zero coupling.** Producers publish to the `audit` exchange and know nothing about consumers. Adding a new destination (e.g., a SIEM feed) means declaring a queue, binding it, and starting a consumer. No producer changes.
- **Independent pace.** The DB writer can be slow (batch inserts) without affecting the search indexer. Each queue buffers independently.
- **Compliance replay.** The stream queue type retains messages for 365 days. An auditor can consume from any offset to replay history, unlike classic queues where consumed messages are gone.
- **Fan-out guarantee.** Every consumer sees every event. No routing logic to get wrong.

### when NOT to use

- **Exactly-once delivery to all destinations.** If it is critical that an event appears in the DB and the search index and the compliance archive or none of them, RabbitMQ cannot provide distributed transactions. Use a transactional outbox pattern instead.
- **High-cardinality filtering.** If different consumers need different subsets of events, a topic exchange with routing keys is more efficient than fanout + client-side filtering.
- **Stream replay with millions of events.** Replaying a year of audit logs through a RabbitMQ stream consumer is slower than querying a database or search index. Use the stream for recent replay and the DB/search index for historical queries.

### failure modes

| failure | consequence | mitigation |
|---------|-------------|------------|
| one consumer falls behind | its queue grows, consuming disk space | set `x-max-length` or `x-max-length-bytes`; alert on queue depth |
| stream segment deleted by retention policy | old events can no longer be replayed | set `x-max-age` generously; archive to cold storage before expiry |
| fanout exchange deleted | all audit events are lost | declare exchange as durable; monitor with health checks |
| consumer processes event but crashes before ack | event is redelivered (duplicate) | make consumers idempotent (use event ID for deduplication) |
| too many queues bound to fanout | each published message is copied N times, multiplying I/O | limit the number of destinations; consider shovel for remote destinations |

---

## pattern E: delayed task scheduler

### problem

Schedule tasks to execute after a delay: send a reminder email in 24 hours, expire a promotion in 7 days, retry a failed webhook in 30 seconds. You want this to work without an external scheduler service, and tasks must survive broker restarts.

### solution design

Use the **TTL + DLX pattern**. Publish messages to "delay" queues with a fixed TTL. When the TTL expires, the message dead-letters to an "execute" queue where workers pick it up.

```
  Publisher                     Delay Queues                     Execute
  ┌──────────┐                  ┌──────────────┐
  │ schedule │──routing_key───▶│ delay-5s      │──(TTL expires)──┐
  │ a task   │  "5s"           │ TTL: 5000     │                 │
  │          │──"30s"────────▶│ delay-30s     │──(TTL expires)──┤
  │          │──"5m"─────────▶│ delay-5m      │──(TTL expires)──┤
  │          │──"1h"─────────▶│ delay-1h      │──(TTL expires)──┤
  └──────────┘                  └──────────────┘                 │
                                                                  ▼
                                                      ┌────────────────────┐
                                                      │ scheduler-execute  │
                                                      │ (direct exchange)  │
                                                      └────────┬───────────┘
                                                               │
                                                      ┌────────▼───────────┐
                                                      │ scheduled-tasks    │
                                                      │ (durable queue)    │
                                                      └────────────────────┘
```

| component | type | details |
|-----------|------|---------|
| `scheduler` | direct exchange | routes to delay queues by routing key |
| `delay-5s` | durable queue | x-message-ttl: 5000, DLX: `scheduler-execute` |
| `delay-30s` | durable queue | x-message-ttl: 30000, DLX: `scheduler-execute` |
| `delay-5m` | durable queue | x-message-ttl: 300000, DLX: `scheduler-execute` |
| `delay-1h` | durable queue | x-message-ttl: 3600000, DLX: `scheduler-execute` |
| `scheduler-execute` | direct exchange | routes expired messages to the task queue |
| `scheduled-tasks` | durable queue | workers consume and execute tasks |

> **Caution: per-message TTL only expires at the head of the queue.** If you put a message with 60s TTL behind a message with 300s TTL in the same queue, the 60s message will not expire until the 300s message ahead of it expires or is consumed. This is why we use separate delay queues with fixed TTLs instead of a single queue with per-message expiration. For truly arbitrary delays, use the [RabbitMQ delayed message exchange plugin](https://github.com/rabbitmq/rabbitmq-delayed-message-exchange).

### getting started

#### rabbitmqctl / management walkthrough

```bash
# declare the scheduler exchange
curl -u guest:guest -X PUT http://localhost:15672/api/exchanges/%2f/scheduler \
  -H "content-type: application/json" \
  -d '{"type": "direct", "durable": true}'

# declare the execute exchange
curl -u guest:guest -X PUT http://localhost:15672/api/exchanges/%2f/scheduler-execute \
  -H "content-type: application/json" \
  -d '{"type": "direct", "durable": true}'

# declare the tasks queue
curl -u guest:guest -X PUT http://localhost:15672/api/queues/%2f/scheduled-tasks \
  -H "content-type: application/json" \
  -d '{"durable": true}'

curl -u guest:guest -X POST \
  http://localhost:15672/api/bindings/%2f/e/scheduler-execute/q/scheduled-tasks \
  -H "content-type: application/json" \
  -d '{"routing_key": "execute"}'

# declare delay queues
for delay in "5s:5000" "30s:30000" "5m:300000" "1h:3600000"; do
  name="${delay%%:*}"
  ttl="${delay##*:}"
  curl -u guest:guest -X PUT "http://localhost:15672/api/queues/%2f/delay-${name}" \
    -H "content-type: application/json" \
    -d "{
      \"durable\": true,
      \"arguments\": {
        \"x-message-ttl\": ${ttl},
        \"x-dead-letter-exchange\": \"scheduler-execute\",
        \"x-dead-letter-routing-key\": \"execute\"
      }
    }"
  curl -u guest:guest -X POST \
    "http://localhost:15672/api/bindings/%2f/e/scheduler/q/delay-${name}" \
    -H "content-type: application/json" \
    -d "{\"routing_key\": \"${name}\"}"
done

# schedule a task with 5-second delay
curl -u guest:guest -X POST http://localhost:15672/api/exchanges/%2f/scheduler/publish \
  -H "content-type: application/json" \
  -d '{
    "properties": {"delivery_mode": 2, "content_type": "application/json"},
    "routing_key": "5s",
    "payload": "{\"task\": \"send_reminder_email\", \"to\": \"alice@example.com\"}",
    "payload_encoding": "string"
  }'

# watch the delay queue drain and the task queue fill
# run this every second for 10 seconds:
for i in $(seq 1 10); do
  echo "=== ${i}s ==="
  docker compose exec rabbitmq rabbitmqctl list_queues name messages 2>/dev/null \
    | grep -E "(delay-5s|scheduled-tasks)"
  sleep 1
done
```

### live coding

#### elixir (amqp library)

```bash
cd elixir/rabbitmq-katas
iex -S mix
```

**Scheduler + executor:**

```elixir
{:ok, conn} = AMQP.Connection.open("amqp://guest:guest@localhost:5672")
{:ok, chan} = AMQP.Channel.open(conn)

# declare exchanges
AMQP.Exchange.declare(chan, "scheduler", :direct, durable: true)
AMQP.Exchange.declare(chan, "scheduler-execute", :direct, durable: true)

# declare the tasks queue
AMQP.Queue.declare(chan, "scheduled-tasks", durable: true)
AMQP.Queue.bind(chan, "scheduled-tasks", "scheduler-execute", routing_key: "execute")

# declare delay queues
delays = [
  {"5s", 5_000},
  {"30s", 30_000},
  {"5m", 300_000},
  {"1h", 3_600_000},
]

for {name, ttl} <- delays do
  queue_name = "delay-#{name}"
  AMQP.Queue.declare(chan, queue_name, durable: true,
    arguments: [
      {"x-message-ttl", :signedint, ttl},
      {"x-dead-letter-exchange", :longstr, "scheduler-execute"},
      {"x-dead-letter-routing-key", :longstr, "execute"}
    ]
  )
  AMQP.Queue.bind(chan, queue_name, "scheduler", routing_key: name)
end

# schedule tasks at different delays
tasks = [
  {"5s", %{task: "send_reminder_email", to: "alice@example.com"}},
  {"5s", %{task: "expire_session", session_id: "sess-abc"}},
  {"30s", %{task: "retry_webhook", url: "https://api.example.com/hook"}},
]

for {delay, task} <- tasks do
  payload = task
    |> Map.put(:scheduled_at, DateTime.utc_now() |> DateTime.to_iso8601())
    |> Jason.encode!()
  AMQP.Basic.publish(chan, "scheduler", delay, payload,
    persistent: true, content_type: "application/json")
  IO.puts("scheduled '#{task.task}' with #{delay} delay")
end

# executor: consume from scheduled-tasks
{:ok, _} = AMQP.Basic.consume(chan, "scheduled-tasks", nil, no_ack: false)

defmodule TaskExecutor do
  def run(chan) do
    receive do
      {:basic_deliver, payload, %{delivery_tag: tag}} ->
        task = Jason.decode!(payload)
        now = DateTime.utc_now() |> DateTime.to_iso8601()
        IO.puts("[executor] running '#{task["task"]}' at #{now} " <>
                "(scheduled at #{task["scheduled_at"]})")
        AMQP.Basic.ack(chan, tag)
        run(chan)

      {:basic_consume_ok, _} ->
        run(chan)
    after
      15_000 -> IO.puts("[executor] idle — no more tasks")
    end
  end
end

IO.puts("\nwaiting for delayed tasks to arrive...")
TaskExecutor.run(chan)

AMQP.Channel.close(chan)
AMQP.Connection.close(conn)
```

#### node.js (amqplib)

```bash
cd nodejs/rabbitmq-katas
npx tsx src/main.ts
```

```typescript
import amqplib from "amqplib";

async function scheduler() {
  const conn = await amqplib.connect("amqp://guest:guest@localhost:5672");
  const chan = await conn.createChannel();

  // declare exchanges
  await chan.assertExchange("scheduler", "direct", { durable: true });
  await chan.assertExchange("scheduler-execute", "direct", { durable: true });

  // declare tasks queue
  await chan.assertQueue("scheduled-tasks", { durable: true });
  await chan.bindQueue("scheduled-tasks", "scheduler-execute", "execute");

  // declare delay queues
  const delays: [string, number][] = [
    ["5s", 5000],
    ["30s", 30000],
    ["5m", 300000],
    ["1h", 3600000],
  ];

  for (const [name, ttl] of delays) {
    const queueName = `delay-${name}`;
    await chan.assertQueue(queueName, {
      durable: true,
      arguments: {
        "x-message-ttl": ttl,
        "x-dead-letter-exchange": "scheduler-execute",
        "x-dead-letter-routing-key": "execute",
      },
    });
    await chan.bindQueue(queueName, "scheduler", name);
  }

  // schedule tasks
  const tasks = [
    { delay: "5s", task: "send_reminder_email", to: "alice@example.com" },
    { delay: "5s", task: "expire_session", session_id: "sess-abc" },
    { delay: "30s", task: "retry_webhook", url: "https://api.example.com/hook" },
  ];

  for (const { delay, ...taskData } of tasks) {
    const payload = JSON.stringify({
      ...taskData,
      scheduled_at: new Date().toISOString(),
    });
    chan.publish("scheduler", delay, Buffer.from(payload), {
      persistent: true,
      contentType: "application/json",
    });
    console.log(`scheduled '${taskData.task}' with ${delay} delay`);
  }

  // executor: consume from scheduled-tasks
  console.log("\nwaiting for delayed tasks to arrive...");

  await chan.consume("scheduled-tasks", (msg) => {
    if (!msg) return;
    const task = JSON.parse(msg.content.toString());
    console.log(
      `[executor] running '${task.task}' at ${new Date().toISOString()} ` +
      `(scheduled at ${task.scheduled_at})`
    );
    chan.ack(msg);
  }, { noAck: false });

  // let tasks expire and execute
  setTimeout(async () => {
    console.log("[executor] shutting down");
    await chan.close();
    await conn.close();
  }, 40000);
}

scheduler().catch(console.error);
```

#### python (pika)

```bash
cd python/rabbitmq-katas
source .venv/bin/activate
python3 src/main.py
```

```python
import pika
import json
from datetime import datetime, timezone

conn = pika.BlockingConnection(
    pika.ConnectionParameters("localhost", 5672, "/",
        pika.PlainCredentials("guest", "guest"))
)
chan = conn.channel()

# declare exchanges
chan.exchange_declare(exchange="scheduler", exchange_type="direct", durable=True)
chan.exchange_declare(exchange="scheduler-execute", exchange_type="direct", durable=True)

# declare tasks queue
chan.queue_declare(queue="scheduled-tasks", durable=True)
chan.queue_bind(queue="scheduled-tasks", exchange="scheduler-execute",
               routing_key="execute")

# declare delay queues
delays = [
    ("5s", 5000),
    ("30s", 30000),
    ("5m", 300000),
    ("1h", 3600000),
]

for name, ttl in delays:
    queue_name = f"delay-{name}"
    chan.queue_declare(queue=queue_name, durable=True, arguments={
        "x-message-ttl": ttl,
        "x-dead-letter-exchange": "scheduler-execute",
        "x-dead-letter-routing-key": "execute",
    })
    chan.queue_bind(queue=queue_name, exchange="scheduler", routing_key=name)

# schedule tasks
tasks = [
    ("5s", {"task": "send_reminder_email", "to": "alice@example.com"}),
    ("5s", {"task": "expire_session", "session_id": "sess-abc"}),
    ("30s", {"task": "retry_webhook", "url": "https://api.example.com/hook"}),
]

for delay, task_data in tasks:
    payload = json.dumps({
        **task_data,
        "scheduled_at": datetime.now(timezone.utc).isoformat(),
    })
    chan.basic_publish(
        exchange="scheduler", routing_key=delay, body=payload,
        properties=pika.BasicProperties(
            delivery_mode=2, content_type="application/json",
        ),
    )
    print(f"scheduled '{task_data['task']}' with {delay} delay")


# executor: consume from scheduled-tasks
def on_task(ch, method, properties, body):
    task = json.loads(body)
    now = datetime.now(timezone.utc).isoformat()
    print(f"[executor] running '{task['task']}' at {now} "
          f"(scheduled at {task['scheduled_at']})")
    ch.basic_ack(delivery_tag=method.delivery_tag)


chan.basic_consume(queue="scheduled-tasks", on_message_callback=on_task,
                   auto_ack=False)

print("\nwaiting for delayed tasks to arrive...")

# stop after 40 seconds
conn.call_later(40, chan.stop_consuming)
chan.start_consuming()

print("[executor] done")
conn.close()
```

### why this works

- **No external scheduler.** The delay is built into the queue infrastructure. No cron jobs, no polling loops, no Redis sorted sets.
- **Survives restarts.** Durable queues + persistent messages = scheduled tasks persist across broker restarts. The TTL timer resumes.
- **Simple to add delay tiers.** Adding a `delay-15m` queue is one declaration + one binding. No code changes to the executor.
- **Predictable timing.** Fixed-TTL queues expire messages reliably because every message in the queue has the same TTL.

### when NOT to use

- **Precise timing required.** RabbitMQ TTL has approximately 1-second granularity. If you need millisecond precision, use a dedicated scheduler.
- **Cancellable tasks.** Messages in a queue cannot be selectively removed. If you need to cancel a scheduled task, you need an external store (database or Redis) to mark tasks as cancelled, and the executor checks before running.
- **Arbitrary delays.** The fixed-queue approach requires a queue per delay tier. For truly arbitrary delays (e.g., "run in 47 minutes"), use the delayed message exchange plugin or an external scheduler.
- **Millions of scheduled tasks.** Each task sits in a queue consuming memory/disk. For very high volumes, consider a database-backed scheduler.

### failure modes

| failure | consequence | mitigation |
|---------|-------------|------------|
| per-message TTL in a single queue | messages expire only at the head; a 60s message behind a 300s message waits 300s | use separate delay queues with fixed TTLs |
| delay queue deleted while messages are waiting | scheduled tasks are lost | declare queues as durable; monitor existence |
| executor crashes | tasks pile up in scheduled-tasks queue; redelivered when executor restarts | run multiple executor instances as competing consumers |
| clock skew between publisher and executor | scheduled_at timestamp appears wrong, but actual delay is correct (based on TTL, not wall clock) | trust the TTL mechanism, not timestamps |
| very long delay (7 days) | messages consume disk for the entire delay period | acceptable for small volumes; for large volumes, use a database with a poll-based scheduler |

---

## general notes

- **Full durability chain.** All five patterns use durable queues + persistent messages + publisher confirms. This is the minimum for production. Without any one of these three, messages can be lost on broker restart.
- **Broker restart survival.** Every pattern is designed so that in-flight work is recovered after a restart. Unacked messages are redelivered. Persistent messages in durable queues are restored from disk.
- **Combine patterns.** In a real system, these patterns compose naturally:
  - An order pipeline (pattern A) publishes to the notification service (pattern B) and the audit log (pattern D).
  - The notification service (pattern B) uses the delayed task scheduler (pattern E) for "send reminder in 24h" emails.
  - The image processing pipeline (pattern C) publishes audit events (pattern D) for compliance tracking.
- **Idempotency is your responsibility.** RabbitMQ guarantees at-least-once delivery with manual acks. It does not guarantee exactly-once. Every consumer should be idempotent or use deduplication.
- **Monitor everything.** Use the management API and Prometheus metrics (exercise 20) to watch queue depths, consumer counts, and message rates in production.

## stretch goals

1. **Combine order pipeline + notifications + audit.** Build a system where `order.created` triggers the payment service (pattern A), which publishes to the notification service (pattern B) to send an order confirmation email, and every step publishes to the audit log (pattern D). Verify that a single order flows through all three subsystems.

2. **Add exponential backoff to the notification retry.** Instead of a single 5-second wait queue, create `notifications-wait-5s`, `notifications-wait-15s`, `notifications-wait-60s`. Your consumer should inspect the `x-death` count and republish to the appropriate wait queue for the current retry level.

3. **Build a cancellable delayed task scheduler.** Store each scheduled task ID in a Redis set. When the executor picks up a task, check Redis first — if the task ID has been removed, skip execution. Publish a cancel command to a separate `scheduler-cancel` queue that removes task IDs from Redis.

4. **Stress-test the image pipeline.** Publish 1000 image jobs, start 10 workers, and monitor throughput using the management API. Calculate average processing time, measure fair distribution across workers, and identify the bottleneck (network, CPU, or broker).

5. **Implement exactly-once semantics for the audit log.** Use a transactional outbox pattern: write the audit event to a database table in the same transaction as the business operation, then have a separate process poll the outbox table and publish to RabbitMQ. Compare this approach to the simple fanout pattern in terms of complexity, latency, and guarantees.
