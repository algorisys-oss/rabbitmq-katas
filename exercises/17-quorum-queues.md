# 17 — quorum queues

[Previous: 16 — reliability under failure](16-reliability-under-failure.md) | [Next: 18 — streams](18-streams.md)

## objective

Declare and use quorum queues — RabbitMQ's replicated queue type built on the Raft consensus algorithm. Understand how they differ from classic queues, how they handle poison messages, and why they are the recommended default for production workloads.

## technical explanation

### what is a quorum queue?

A quorum queue replicates its contents across multiple nodes in a RabbitMQ cluster using the Raft consensus protocol. A write (publish or ack) is considered committed only when a majority (quorum) of replicas have persisted it. This means a quorum queue can survive the loss of a minority of nodes without losing messages.

For a 3-node cluster:
- Quorum = 2 (majority of 3)
- Survives 1 node failure
- Requires at least 2 nodes to accept writes

For a 5-node cluster:
- Quorum = 3
- Survives 2 node failures

### declaration

A quorum queue is declared by setting the `x-queue-type` argument to `quorum`:

```
x-queue-type: quorum
```

Quorum queues are always durable and always replicated. You cannot create a transient or exclusive quorum queue.

### differences from classic queues

| feature | classic queue | quorum queue |
|---------|--------------|--------------|
| replication | single node (or deprecated mirrored) | Raft-based, across cluster |
| durability | durable or transient | always durable |
| exclusive | yes | **no** |
| priority | yes (`x-max-priority`) | **no** |
| non-durable | yes | **no** |
| lazy mode | yes (`x-queue-mode: lazy`) | not needed — quorum queues write to disk by default |
| poison message handling | no built-in limit | `x-delivery-limit` — dead-letters after N redeliveries |
| TTL (per-message) | yes | yes (RabbitMQ 3.10+) |
| TTL (per-queue) | yes | yes |
| max-length | yes | yes |
| dead-lettering | yes | yes |
| global QoS (`basic.qos` with `global: true`) | yes | **no** — only per-consumer prefetch |

### poison message handling

A poison message is one that causes the consumer to crash or reject it repeatedly. In a classic queue, this message stays at the head of the queue forever, blocking all other messages (head-of-line blocking).

Quorum queues solve this with the `x-delivery-limit` argument. When a message has been delivered (and rejected/nacked) more times than the limit, it is dead-lettered (if a dead-letter exchange is configured) or dropped.

```
x-delivery-limit: 5
```

The delivery count is tracked in the `x-delivery-count` message header.

### memory management

Quorum queues can limit how many messages are kept in memory (the rest stay on disk):

- `x-max-in-memory-length` — maximum number of messages in memory
- `x-max-in-memory-bytes` — maximum total bytes in memory

These arguments are useful to keep the memory footprint of a quorum queue predictable when messages are being published faster than they are consumed.

### leader election and rebalancing

Each quorum queue has one leader and N-1 followers. The leader handles all reads and writes; followers replicate. If the leader node goes down, a follower with the most up-to-date log is elected leader automatically. You can trigger a leader rebalance across the cluster:

```bash
docker compose -f docker-compose.cluster.yml exec rabbitmq1 rabbitmqctl rebalance quorum
```

> **Caution**: Quorum queues have higher latency than classic queues for low-throughput scenarios. The Raft protocol requires disk writes and inter-node communication for every operation. For a single message, a classic queue on a single node will always be faster. The benefit of quorum queues is safety, not speed.

> **Tip**: Quorum queues are the recommended default for production workloads. They survive node failures, handle poison messages with delivery limits, and replace the deprecated classic mirrored queues. Use classic queues only when you need features quorum queues do not support (exclusive queues, priority queues).

> **Note**: A minimum of 3 nodes is recommended for quorum queues. With 2 nodes, losing 1 node means losing quorum (you need 2 out of 2, which is all of them). With 3 nodes, you can lose 1 and still have a quorum of 2.

## getting started

### 1. start the 3-node cluster

```bash
docker compose -f docker-compose.cluster.yml up -d

# wait for all nodes
docker compose -f docker-compose.cluster.yml exec rabbitmq1 rabbitmqctl await_startup
docker compose -f docker-compose.cluster.yml exec rabbitmq2 rabbitmqctl await_startup
docker compose -f docker-compose.cluster.yml exec rabbitmq3 rabbitmqctl await_startup
```

### 2. verify the cluster

```bash
docker compose -f docker-compose.cluster.yml exec rabbitmq1 rabbitmqctl cluster_status

# you should see all 3 nodes listed under "Running Nodes"
```

### 3. declare a quorum queue via the management API

```bash
curl -s -u guest:guest -X PUT \
  -H "content-type: application/json" \
  -d '{"durable":true,"arguments":{"x-queue-type":"quorum","x-delivery-limit":5}}' \
  http://localhost:15673/api/queues/%2f/orders

# verify it was created as a quorum queue
curl -s -u guest:guest http://localhost:15673/api/queues/%2f/orders | python3 -m json.tool
# look for "type": "quorum" and "arguments": {"x-queue-type": "quorum", "x-delivery-limit": 5}
```

### 4. inspect quorum queue membership

```bash
docker compose -f docker-compose.cluster.yml exec rabbitmq1 \
  rabbitmqctl list_queues name type leader members online

# output shows which node is leader, which are members, and which are online
```

### 5. explore in the management UI

Open [http://localhost:15673](http://localhost:15673). Navigate to **Queues** > `orders`. The queue detail page shows:

- **Type**: quorum
- **Leader**: which node is the current leader
- **Members**: all replica nodes
- **Arguments**: `x-queue-type`, `x-delivery-limit`, etc.

## live coding

### elixir (amqp library)

```bash
cd elixir/rabbitmq-katas
iex -S mix
```

#### declare and publish to a quorum queue

```elixir
# connect to node 1 of the cluster
{:ok, conn} = AMQP.Connection.open("amqp://guest:guest@localhost:5673")
{:ok, chan} = AMQP.Channel.open(conn)

# declare a quorum queue with delivery limit
{:ok, _} = AMQP.Queue.declare(chan, "orders",
  durable: true,
  arguments: [
    {"x-queue-type", :longstr, "quorum"},
    {"x-delivery-limit", :long, 5}
  ]
)

# enable publisher confirms
:ok = AMQP.Confirm.select(chan)

# publish a persistent message
:ok = AMQP.Basic.publish(chan, "", "orders", "order-001",
  persistent: true,
  message_id: "order-001"
)

# wait for confirm — with quorum queues, the confirm arrives after
# a majority of replicas have written the message
:ok = AMQP.Confirm.wait_for_confirms(chan, 10_000)
IO.puts("Message confirmed by quorum")
```

#### consume with manual ack and observe delivery count

```elixir
{:ok, _consumer_tag} = AMQP.Basic.consume(chan, "orders")

receive do
  {:basic_deliver, payload, %{delivery_tag: tag, headers: headers}} ->
    # x-delivery-count header is present if the message has been redelivered
    delivery_count = case headers do
      nil -> 0
      _ ->
        case List.keyfind(headers, "x-delivery-count", 0) do
          {"x-delivery-count", _, count} -> count
          nil -> 0
        end
    end

    IO.puts("Received: #{payload} (delivery_count: #{delivery_count})")

    # simulate a poison message by rejecting it
    AMQP.Basic.reject(chan, tag, requeue: true)
    IO.puts("Rejected — will be redelivered (up to x-delivery-limit times)")
end

AMQP.Channel.close(chan)
AMQP.Connection.close(conn)
```

#### test node failure

```elixir
# publish several messages
for i <- 1..10 do
  :ok = AMQP.Basic.publish(chan, "", "orders", "order-#{i}", persistent: true)
end
:ok = AMQP.Confirm.wait_for_confirms(chan, 10_000)
IO.puts("10 messages confirmed by quorum")

# now, in another terminal, stop the leader node:
#   docker compose -f docker-compose.cluster.yml stop rabbitmq1
#
# reconnect to another node:
# {:ok, conn2} = AMQP.Connection.open("amqp://guest:guest@localhost:5674")
# {:ok, chan2} = AMQP.Channel.open(conn2)
# all 10 messages should still be available on the new leader
```

### node.js (amqplib)

```bash
cd nodejs/rabbitmq-katas
npx tsx
```

#### declare and publish

```javascript
import amqplib from "amqplib";

async function main() {
  const conn = await amqplib.connect("amqp://guest:guest@localhost:5673");
  const ch = await conn.createConfirmChannel();

  // declare a quorum queue
  await ch.assertQueue("orders", {
    durable: true,
    arguments: {
      "x-queue-type": "quorum",
      "x-delivery-limit": 5,
    },
  });

  // publish
  ch.sendToQueue("orders", Buffer.from("order-001"), {
    persistent: true,
    messageId: "order-001",
  });

  await ch.waitForConfirms();
  console.log("Message confirmed by quorum");

  await ch.close();
  await conn.close();
}

main();
```

#### consume and observe poison message handling

```javascript
import amqplib from "amqplib";

async function consume() {
  const conn = await amqplib.connect("amqp://guest:guest@localhost:5673");
  const ch = await conn.createChannel();
  ch.prefetch(1);

  await ch.assertQueue("orders", {
    durable: true,
    arguments: {
      "x-queue-type": "quorum",
      "x-delivery-limit": 5,
    },
  });

  ch.consume("orders", (msg) => {
    if (!msg) return;

    const deliveryCount = msg.properties.headers?.["x-delivery-count"] ?? 0;
    console.log(
      `Received: ${msg.content.toString()} ` +
      `(delivery_count: ${deliveryCount}, redelivered: ${msg.fields.redelivered})`
    );

    // simulate a poison message — reject and requeue
    ch.nack(msg, false, true);
    console.log("Nacked — will be redelivered until x-delivery-limit is reached");
  });

  console.log("Consuming — watch the delivery count increment...");
}

consume();
```

#### quorum queue with memory limits

```javascript
import amqplib from "amqplib";

async function main() {
  const conn = await amqplib.connect("amqp://guest:guest@localhost:5673");
  const ch = await conn.createChannel();

  // quorum queue with memory limits
  await ch.assertQueue("orders-bounded", {
    durable: true,
    arguments: {
      "x-queue-type": "quorum",
      "x-delivery-limit": 3,
      "x-max-in-memory-length": 1000,       // keep at most 1000 messages in RAM
      "x-max-in-memory-bytes": 10485760,     // keep at most 10 MB in RAM
    },
  });

  console.log("Quorum queue with memory limits declared");

  await ch.close();
  await conn.close();
}

main();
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

connection = pika.BlockingConnection(
    pika.ConnectionParameters(host="localhost", port=5673,
                              credentials=pika.PlainCredentials("guest", "guest"))
)
channel = connection.channel()

# declare a quorum queue with delivery limit
channel.queue_declare(
    queue="orders",
    durable=True,
    arguments={
        "x-queue-type": "quorum",
        "x-delivery-limit": 5,
    },
)

# enable publisher confirms
channel.confirm_delivery()

# publish a persistent message
channel.basic_publish(
    exchange="",
    routing_key="orders",
    body="order-001",
    properties=pika.BasicProperties(
        delivery_mode=pika.DeliveryMode.Persistent,
        message_id="order-001",
    ),
)
print("Message confirmed by quorum")

connection.close()
```

#### consume and simulate poison message

```python
import pika

connection = pika.BlockingConnection(
    pika.ConnectionParameters(host="localhost", port=5673,
                              credentials=pika.PlainCredentials("guest", "guest"))
)
channel = connection.channel()
channel.queue_declare(
    queue="orders",
    durable=True,
    arguments={"x-queue-type": "quorum", "x-delivery-limit": 5},
)
channel.basic_qos(prefetch_count=1)

def on_message(ch, method, properties, body):
    headers = properties.headers or {}
    delivery_count = headers.get("x-delivery-count", 0)
    print(f"Received: {body.decode()} (delivery_count: {delivery_count}, "
          f"redelivered: {method.redelivered})")

    # simulate a poison message by rejecting
    ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
    print(f"Nacked — delivery_count will increment (limit: 5)")

    # after 5 rejections, the message will be dead-lettered or dropped

channel.basic_consume(queue="orders", on_message_callback=on_message)
print("Consuming — watch delivery count increment until x-delivery-limit...")
channel.start_consuming()
```

#### test node failure from Python

```python
import pika

# connect to node 1
conn1 = pika.BlockingConnection(
    pika.ConnectionParameters(host="localhost", port=5673,
                              credentials=pika.PlainCredentials("guest", "guest"))
)
ch1 = conn1.channel()
ch1.queue_declare(queue="orders", durable=True,
                  arguments={"x-queue-type": "quorum", "x-delivery-limit": 5})
ch1.confirm_delivery()

# publish 10 messages
for i in range(10):
    ch1.basic_publish(exchange="", routing_key="orders", body=f"order-{i:03d}",
                      properties=pika.BasicProperties(delivery_mode=2))
print("10 messages confirmed")
conn1.close()

# now stop node 1:  docker compose -f docker-compose.cluster.yml stop rabbitmq1
# then connect to node 2 and verify all messages are still available:
#
# conn2 = pika.BlockingConnection(
#     pika.ConnectionParameters(host="localhost", port=5674, ...)
# )
# ch2 = conn2.channel()
# result = ch2.queue_declare(queue="orders", passive=True)
# print(f"Messages on new leader: {result.method.message_count}")  # should be 10
```

## validation

### verify quorum queue type and membership

```bash
# list queues with type info
docker compose -f docker-compose.cluster.yml exec rabbitmq1 \
  rabbitmqctl list_queues name type leader members online messages

# expected output:
# orders   quorum   rabbit@rabbitmq1   [rabbit@rabbitmq1, rabbit@rabbitmq2, rabbit@rabbitmq3]   [rabbit@rabbitmq1, rabbit@rabbitmq2, rabbit@rabbitmq3]   0

# via the management API
curl -s -u guest:guest http://localhost:15673/api/queues/%2f/orders | python3 -m json.tool
```

### verify node failure resilience

```bash
# publish 5 messages
for i in $(seq 1 5); do
  curl -s -u guest:guest -X POST \
    -H "content-type: application/json" \
    -d "{\"properties\":{\"delivery_mode\":2},\"routing_key\":\"orders\",\"payload\":\"order-$i\",\"payload_encoding\":\"string\"}" \
    http://localhost:15673/api/exchanges/%2f/amq.default/publish
done

# verify 5 messages
docker compose -f docker-compose.cluster.yml exec rabbitmq1 \
  rabbitmqctl list_queues name messages
# orders   5

# stop the leader node
docker compose -f docker-compose.cluster.yml stop rabbitmq1

# verify messages are still available on another node
docker compose -f docker-compose.cluster.yml exec rabbitmq2 \
  rabbitmqctl list_queues name messages
# orders   5  (new leader elected, messages preserved)

# bring node 1 back
docker compose -f docker-compose.cluster.yml start rabbitmq1
docker compose -f docker-compose.cluster.yml exec rabbitmq1 rabbitmqctl await_startup
```

### verify poison message dead-lettering

```bash
# declare a DLX and DLQ
curl -s -u guest:guest -X PUT \
  -H "content-type: application/json" \
  -d '{"type":"direct","durable":true}' \
  http://localhost:15673/api/exchanges/%2f/orders.dlx

curl -s -u guest:guest -X PUT \
  -H "content-type: application/json" \
  -d '{"durable":true}' \
  http://localhost:15673/api/queues/%2f/orders.dlq

curl -s -u guest:guest -X POST \
  -H "content-type: application/json" \
  -d '{"routing_key":"orders"}' \
  http://localhost:15673/api/bindings/%2f/e/orders.dlx/q/orders.dlq

# re-declare orders queue with DLX (delete and recreate if needed)
curl -s -u guest:guest -X DELETE http://localhost:15673/api/queues/%2f/orders
curl -s -u guest:guest -X PUT \
  -H "content-type: application/json" \
  -d '{"durable":true,"arguments":{"x-queue-type":"quorum","x-delivery-limit":3,"x-dead-letter-exchange":"orders.dlx","x-dead-letter-routing-key":"orders"}}' \
  http://localhost:15673/api/queues/%2f/orders

# publish a message and reject it 3 times using the Python consumer above
# after 3 rejections, check the DLQ:
docker compose -f docker-compose.cluster.yml exec rabbitmq1 \
  rabbitmqctl list_queues name messages
# orders       0
# orders.dlq   1  (poison message moved here)
```

## failure modes and tradeoffs

| failure | symptom | mitigation |
|---------|---------|------------|
| declaring quorum queue on single node | works, but no replication benefit | use a minimum 3-node cluster |
| setting `exclusive: true` | `PRECONDITION_FAILED` error | exclusive queues are not supported for quorum type |
| setting `durable: false` | `PRECONDITION_FAILED` error | quorum queues are always durable |
| losing majority of nodes | queue becomes unavailable (no leader can be elected) | maintain at least N/2+1 nodes; monitor node health |
| no `x-delivery-limit` | poison messages block the queue head indefinitely | always set a delivery limit; configure a dead-letter exchange |
| high latency under low throughput | Raft protocol overhead for single messages | accept the tradeoff for safety, or use classic queues for non-critical, high-speed temporary queues |
| leader on overloaded node | all read/write operations bottleneck on one node | rebalance leaders: `rabbitmqctl rebalance quorum` |

## stretch goal

1. Declare a quorum queue with `x-delivery-limit: 3` and a dead-letter exchange.
2. Write a consumer that simulates a bug by always rejecting messages.
3. Publish a message and watch it bounce 3 times (check the `x-delivery-count` header each time).
4. Verify the message arrives in the dead-letter queue after the 3rd rejection.
5. Then stop one node in the cluster while the producer is publishing a steady stream. Verify that no messages are lost and the queue fails over to a new leader. Use `rabbitmqctl list_queues name leader` to observe the leader change.
