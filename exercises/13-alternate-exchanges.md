# 13 — alternate exchanges

[Previous: 12 — TTL and expiration](12-ttl-and-expiration.md) | [Next: 14 — priority queues](14-priority-queues.md)

## objective

Configure alternate exchanges to capture messages that cannot be routed to any queue, providing a safety net against silent message loss and enabling audit logging for unroutable messages.

## technical explanation

When a message is published to an exchange and no queue binding matches the routing key, the message is normally discarded silently. An **alternate exchange** (AE) catches these unroutable messages by acting as a fallback.

### how it works

You configure an alternate exchange by setting the `alternate-exchange` argument when declaring an exchange:

```
primary-exchange (alternate-exchange → "ae-exchange")
    │
    ├── binding: routing_key = "orders"  →  orders-queue
    ├── binding: routing_key = "payments" →  payments-queue
    │
    └── (no match for routing_key = "unknown")
            │
            └── ae-exchange (fanout) → unroutable-queue
```

When a message published to `primary-exchange` with routing key `"unknown"` finds no matching binding, RabbitMQ automatically republishes it to `ae-exchange` instead of dropping it.

### key rules

| rule | detail |
|------|--------|
| AE is set per exchange | declare with `alternate-exchange` argument |
| AE is a normal exchange | it can be any type (direct, fanout, topic, headers) |
| AE can have its own AE | chaining is allowed — if the AE also cannot route, its own AE is tried |
| AE takes precedence over mandatory | if an AE is configured, `basic.return` is **not** sent even with `mandatory: true` |
| AE does not apply to dead-lettering | DLX and AE are independent mechanisms |

### recommended pattern

Use a **fanout** exchange as the alternate exchange. Since fanout ignores routing keys and delivers to all bound queues, it guarantees that every unroutable message is captured regardless of the routing key.

> **Tip:** use a fanout exchange as the alternate exchange to catch everything. A direct or topic AE requires its own bindings and can itself fail to route.

> **Caution:** the `mandatory` flag and alternate exchanges interact in a way that surprises many developers. When an AE is configured, the message is considered "routed" (to the AE), so the broker will **not** send a `basic.return` even if `mandatory` is set. If you rely on `basic.return` for unroutable message detection, AE silently overrides that behavior.

> **Note:** alternate exchanges can themselves have alternate exchanges, forming a chain. If `AE-1` cannot route, it tries `AE-2`, and so on. In practice, a single fanout AE is almost always sufficient.

## getting started

### rabbitmqctl

```bash
# list exchanges (look for alternate-exchange in arguments)
docker compose exec rabbitmq rabbitmqctl list_exchanges name type arguments --formatter pretty_table

# set an alternate exchange via policy (can be changed at runtime)
docker compose exec rabbitmq rabbitmqctl set_policy ae-policy "^primary-" \
  '{"alternate-exchange": "ae-exchange"}' --apply-to exchanges

# list policies
docker compose exec rabbitmq rabbitmqctl list_policies --formatter pretty_table
```

### management API

```bash
# create the alternate exchange (fanout to catch everything)
curl -u guest:guest -X PUT http://localhost:15672/api/exchanges/%2f/ae-exchange \
  -H "content-type: application/json" \
  -d '{"type": "fanout", "durable": true}'

# create a catch-all queue and bind it to the AE
curl -u guest:guest -X PUT http://localhost:15672/api/queues/%2f/unroutable-queue \
  -H "content-type: application/json" \
  -d '{"durable": true}'

curl -u guest:guest -X POST http://localhost:15672/api/bindings/%2f/e/ae-exchange/q/unroutable-queue \
  -H "content-type: application/json" \
  -d '{}'

# create the primary exchange with the alternate-exchange argument
curl -u guest:guest -X PUT http://localhost:15672/api/exchanges/%2f/primary-exchange \
  -H "content-type: application/json" \
  -d '{"type": "direct", "durable": true, "arguments": {"alternate-exchange": "ae-exchange"}}'

# create a queue that only matches "orders"
curl -u guest:guest -X PUT http://localhost:15672/api/queues/%2f/orders-queue \
  -H "content-type: application/json" \
  -d '{"durable": true}'

curl -u guest:guest -X POST http://localhost:15672/api/bindings/%2f/e/primary-exchange/q/orders-queue \
  -H "content-type: application/json" \
  -d '{"routing_key": "orders"}'

# publish a message that matches — goes to orders-queue
curl -u guest:guest -X POST http://localhost:15672/api/exchanges/%2f/primary-exchange/publish \
  -H "content-type: application/json" \
  -d '{"properties": {}, "routing_key": "orders", "payload": "order-123", "payload_encoding": "string"}'

# publish a message that does NOT match — goes to unroutable-queue via AE
curl -u guest:guest -X POST http://localhost:15672/api/exchanges/%2f/primary-exchange/publish \
  -H "content-type: application/json" \
  -d '{"properties": {}, "routing_key": "unknown-key", "payload": "lost-message", "payload_encoding": "string"}'

# verify: orders-queue should have 1, unroutable-queue should have 1
curl -s -u guest:guest http://localhost:15672/api/queues/%2f/orders-queue \
  | python3 -c "import sys,json; print(f'orders-queue: {json.load(sys.stdin)[\"messages\"]} messages')"
curl -s -u guest:guest http://localhost:15672/api/queues/%2f/unroutable-queue \
  | python3 -c "import sys,json; print(f'unroutable-queue: {json.load(sys.stdin)[\"messages\"]} messages')"
```

### management UI

1. Open http://localhost:15672 and go to the **Exchanges** tab.
2. Click `primary-exchange`. Under **Arguments**, confirm `alternate-exchange` is set.
3. Check the **Bindings** section to see only the `orders` binding.
4. Go to the **Queues** tab and verify message counts in `orders-queue` and `unroutable-queue`.

## live coding

### elixir (amqp library)

```bash
cd elixir/rabbitmq-katas
iex -S mix
```

```elixir
{:ok, conn} = AMQP.Connection.open("amqp://guest:guest@localhost:5672")
{:ok, chan} = AMQP.Channel.open(conn)

# ── declare the alternate exchange (fanout) ──
AMQP.Exchange.declare(chan, "ae-exchange", :fanout, durable: true)
AMQP.Queue.declare(chan, "unroutable-queue", durable: true)
AMQP.Queue.bind(chan, "unroutable-queue", "ae-exchange")

# ── declare the primary exchange with alternate-exchange ──
AMQP.Exchange.declare(chan, "primary-exchange", :direct,
  durable: true,
  arguments: [{"alternate-exchange", :longstr, "ae-exchange"}]
)

# ── bind a queue for "orders" only ──
AMQP.Queue.declare(chan, "orders-queue", durable: true)
AMQP.Queue.bind(chan, "orders-queue", "primary-exchange", routing_key: "orders")

# ── publish a routable message ──
AMQP.Basic.publish(chan, "primary-exchange", "orders", "order-123")
IO.puts("published 'order-123' with routing_key 'orders' -> orders-queue")

# ── publish an unroutable message ──
AMQP.Basic.publish(chan, "primary-exchange", "unknown-key", "lost-message")
IO.puts("published 'lost-message' with routing_key 'unknown-key' -> unroutable-queue (via AE)")

# ── verify ──
{:ok, %{message_count: orders}} = AMQP.Queue.status(chan, "orders-queue")
{:ok, %{message_count: unroutable}} = AMQP.Queue.status(chan, "unroutable-queue")
IO.puts("orders-queue: #{orders} messages")
IO.puts("unroutable-queue: #{unroutable} messages")

# ── consume from unroutable-queue to inspect ──
case AMQP.Basic.get(chan, "unroutable-queue", no_ack: true) do
  {:ok, body, meta} ->
    IO.puts("unroutable message body: #{body}")
    IO.puts("original exchange: #{meta.exchange}")
    IO.puts("original routing_key: #{meta.routing_key}")
  {:empty, _} ->
    IO.puts("no messages in unroutable-queue")
end

# ── demonstrate mandatory flag with AE ──
# register a return handler
AMQP.Basic.return(chan, self())

# publish with mandatory: true to an exchange with AE
AMQP.Basic.publish(chan, "primary-exchange", "nonexistent", "should-not-return",
  mandatory: true
)

receive do
  {:basic_return, _payload, _meta} ->
    IO.puts("got basic.return — this should NOT happen with AE configured")
after
  2_000 ->
    IO.puts("no basic.return received — AE absorbed the message (expected)")
end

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

  // declare the alternate exchange (fanout)
  await chan.assertExchange("ae-exchange", "fanout", { durable: true });
  await chan.assertQueue("unroutable-queue", { durable: true });
  await chan.bindQueue("unroutable-queue", "ae-exchange", "");

  // declare the primary exchange with alternate-exchange
  await chan.assertExchange("primary-exchange", "direct", {
    durable: true,
    arguments: { "alternate-exchange": "ae-exchange" },
  });

  // bind a queue for "orders" only
  await chan.assertQueue("orders-queue", { durable: true });
  await chan.bindQueue("orders-queue", "primary-exchange", "orders");

  // publish a routable message
  chan.publish("primary-exchange", "orders", Buffer.from("order-123"));
  console.log("published 'order-123' with routing_key 'orders' -> orders-queue");

  // publish an unroutable message
  chan.publish("primary-exchange", "unknown-key", Buffer.from("lost-message"));
  console.log(
    "published 'lost-message' with routing_key 'unknown-key' -> unroutable-queue (via AE)"
  );

  // small delay for messages to be routed
  await new Promise((r) => setTimeout(r, 500));

  // verify
  const ordersInfo = await chan.checkQueue("orders-queue");
  const unroutableInfo = await chan.checkQueue("unroutable-queue");
  console.log(`orders-queue: ${ordersInfo.messageCount} messages`);
  console.log(`unroutable-queue: ${unroutableInfo.messageCount} messages`);

  // consume from unroutable-queue to inspect
  const msg = await chan.get("unroutable-queue", { noAck: true });
  if (msg) {
    console.log(`unroutable message body: ${msg.content.toString()}`);
    console.log(`original exchange: ${msg.fields.exchange}`);
    console.log(`original routing_key: ${msg.fields.routingKey}`);
  }

  // demonstrate mandatory flag with AE
  // with a confirm channel we can observe the interaction
  const confirmChan = await conn.createConfirmChannel();
  confirmChan.on("return", (msg) => {
    console.log(
      "got basic.return — this should NOT happen with AE configured"
    );
  });

  confirmChan.publish(
    "primary-exchange",
    "nonexistent",
    Buffer.from("should-not-return"),
    { mandatory: true }
  );

  await new Promise((r) => setTimeout(r, 2000));
  console.log("no basic.return received — AE absorbed the message (expected)");

  await confirmChan.close();
  await chan.close();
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

conn = pika.BlockingConnection(
    pika.ConnectionParameters("localhost", 5672, "/",
        pika.PlainCredentials("guest", "guest"))
)
chan = conn.channel()

# declare the alternate exchange (fanout)
chan.exchange_declare(exchange="ae-exchange", exchange_type="fanout", durable=True)
chan.queue_declare(queue="unroutable-queue", durable=True)
chan.queue_bind(queue="unroutable-queue", exchange="ae-exchange")

# declare the primary exchange with alternate-exchange
chan.exchange_declare(
    exchange="primary-exchange",
    exchange_type="direct",
    durable=True,
    arguments={"alternate-exchange": "ae-exchange"},
)

# bind a queue for "orders" only
chan.queue_declare(queue="orders-queue", durable=True)
chan.queue_bind(queue="orders-queue", exchange="primary-exchange", routing_key="orders")

# publish a routable message
chan.basic_publish(exchange="primary-exchange", routing_key="orders", body="order-123")
print("published 'order-123' with routing_key 'orders' -> orders-queue")

# publish an unroutable message
chan.basic_publish(exchange="primary-exchange", routing_key="unknown-key", body="lost-message")
print("published 'lost-message' with routing_key 'unknown-key' -> unroutable-queue (via AE)")

# verify
orders_res = chan.queue_declare(queue="orders-queue", passive=True)
unroutable_res = chan.queue_declare(queue="unroutable-queue", passive=True)
print(f"orders-queue: {orders_res.method.message_count} messages")
print(f"unroutable-queue: {unroutable_res.method.message_count} messages")

# consume from unroutable-queue to inspect
method, properties, body = chan.basic_get(queue="unroutable-queue", auto_ack=True)
if method:
    print(f"unroutable message body: {body.decode()}")
    print(f"original exchange: {method.exchange}")
    print(f"original routing_key: {method.routing_key}")

# demonstrate mandatory flag with AE
# with mandatory=True and an AE configured, no basic.return is sent
returns = []

def on_return(ch, method, properties, body):
    returns.append(body)
    print("got basic.return — this should NOT happen with AE configured")

chan.add_on_return_callback(on_return)
chan.basic_publish(
    exchange="primary-exchange",
    routing_key="nonexistent",
    body="should-not-return",
    mandatory=True,
)

# process events for a moment
conn.process_data_events(time_limit=2)
if not returns:
    print("no basic.return received — AE absorbed the message (expected)")

conn.close()
```

## validation

1. **Routable messages arrive at the correct queue.** After publishing with routing key `"orders"`, the `orders-queue` should have 1 message.

2. **Unroutable messages land in the catch-all queue.** After publishing with routing key `"unknown-key"`, the `unroutable-queue` should have 1 message via the alternate exchange.

3. **Mandatory flag is suppressed by AE.** Publishing with `mandatory: true` to an exchange with an AE should **not** trigger a `basic.return`.

4. **Unroutable messages retain original metadata.** Messages in the `unroutable-queue` should have the original routing key, exchange, headers, and body intact.

```bash
# verify queue counts
curl -s -u guest:guest http://localhost:15672/api/queues/%2f \
  | python3 -c "
import sys, json
for q in json.load(sys.stdin):
    if q['name'] in ('orders-queue', 'unroutable-queue'):
        print(f\"{q['name']}: {q['messages']} messages\")
"

# peek at the unroutable message
curl -s -u guest:guest -X POST http://localhost:15672/api/queues/%2f/unroutable-queue/get \
  -H "content-type: application/json" \
  -d '{"count": 1, "ackmode": "ack_requeue_true", "encoding": "auto"}' \
  | python3 -m json.tool
```

## failure modes and tradeoffs

| failure mode | consequence | mitigation |
|-------------|-------------|------------|
| AE exchange does not exist | unroutable messages are silently dropped (same as no AE) | always declare the AE before declaring the primary exchange |
| no queue bound to AE | messages reach the AE but are not routed — still lost | bind at least one catch-all queue to the AE |
| AE is a direct/topic exchange without matching bindings | messages routed to AE still do not match — lost | use fanout as the AE type to guarantee capture |
| mandatory flag ignored | developers expecting `basic.return` for monitoring miss unroutable messages | choose one strategy: AE for capture, or mandatory for notification — not both |
| exchange redeclare conflict | changing `alternate-exchange` on an existing exchange causes `PRECONDITION_FAILED` | delete and recreate the exchange, or use policies |
| unroutable-queue grows unbounded | if nobody consumes the catch-all queue, it accumulates messages forever | set `x-max-length` or `x-message-ttl` on the catch-all queue; monitor its size |

## stretch goal

Build an **audit logging** system using alternate exchanges:

1. Create a `service-exchange` (topic type) with an AE pointing to `audit-exchange` (fanout).
2. Bind service queues for known routing patterns: `user.*`, `order.*`, `payment.*`.
3. Bind an `audit-queue` to `audit-exchange`.
4. Write a consumer for `audit-queue` that logs every unroutable message with its routing key, timestamp, and body to stdout (simulating a log aggregation service).
5. Publish messages with both valid routing keys (e.g., `user.created`) and invalid ones (e.g., `inventory.updated`). Verify that valid messages go to the service queues and invalid ones land in the audit log.
6. Add a TTL and max-length to the `audit-queue` so it acts as a bounded ring buffer.
