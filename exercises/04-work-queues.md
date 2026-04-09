# 04 — work queues

[Previous: 03 — exchanges and bindings](03-exchanges-and-bindings.md) | [Next: 05 — publish/subscribe](05-publish-subscribe.md)

## objective

Distribute tasks across multiple competing consumers using a work queue. Understand round-robin dispatch, fair dispatch with `prefetch_count`, and the difference between auto-ack and manual acknowledgment.

## technical explanation

### the work queue pattern

A work queue (also called a task queue) distributes time-consuming tasks among multiple workers. A producer publishes tasks to a queue, and multiple consumers (workers) pull tasks from the same queue. Each task is delivered to exactly **one** consumer — this is the competing consumers pattern.

```
                        ┌──────────┐
                        │ Worker 1 │
┌──────────┐   queue    ├──────────┤
│ Producer │ ──────── > │ Worker 2 │
└──────────┘            ├──────────┤
                        │ Worker 3 │
                        └──────────┘
```

### round-robin dispatch (default)

By default, RabbitMQ dispatches messages in a round-robin fashion. If you have 3 consumers, consumer 1 gets message 1, consumer 2 gets message 2, consumer 3 gets message 3, consumer 1 gets message 4, and so on. The broker does not look at the number of unacknowledged messages per consumer — it blindly rotates.

Problem: if one consumer is slow (processing a heavy task), it accumulates a backlog of pre-fetched messages while fast consumers sit idle.

### fair dispatch with prefetch_count

Setting `prefetch_count` (also called QoS / quality of service) tells the broker: "do not send me more than N unacknowledged messages at a time." When combined with manual acknowledgment, this creates **fair dispatch** — the broker sends the next message to whichever consumer has capacity.

| prefetch_count | behavior |
|----------------|----------|
| 0 (default) | unlimited — broker pushes all available messages as fast as it can |
| 1 | strict fairness — each consumer gets at most 1 unacked message |
| 10–50 | practical range for most workloads — balances fairness with throughput |
| 250+ | effectively a batch; good for high-throughput, low-latency-per-message scenarios |

### message acknowledgment

| mode | how it works | risk |
|------|-------------|------|
| **auto-ack** (`no_ack: true`) | message is considered acknowledged the moment it is delivered to the consumer | if the consumer crashes before processing, the message is **lost forever** |
| **manual ack** | consumer explicitly sends `ack` after successful processing | safe — if the consumer crashes, the broker redelivers the message to another consumer |
| **reject / nack** | consumer explicitly refuses the message; can optionally requeue | use for poison messages or conditional processing |

With manual ack, if a consumer dies without acknowledging, the broker detects the closed channel (or missed heartbeat) and redelivers all unacknowledged messages to other consumers.

### the redelivered flag

When a message is redelivered (because a consumer crashed or rejected it), the `redelivered` flag in the message metadata is set to `true`. This is your only signal that the message may have been partially processed. Use it to implement idempotent handling.

## getting started

### set up the work queue

```bash
# declare a durable work queue
curl -s -u guest:guest -X PUT http://localhost:15672/api/queues/%2f/work \
  -H "content-type: application/json" \
  -d '{"durable":true}'

# publish 10 test tasks
for i in $(seq 1 10); do
  curl -s -u guest:guest -X POST http://localhost:15672/api/exchanges/%2f/amq.default/publish \
    -H "content-type: application/json" \
    -d "{\"properties\":{\"delivery_mode\":2},\"routing_key\":\"work\",\"payload\":\"task-$i\",\"payload_encoding\":\"string\"}"
done

# verify
docker compose exec rabbitmq rabbitmqctl list_queues name messages consumers
```

### observe round-robin in the management UI

Open [http://localhost:15672/#/queues/%2F/work](http://localhost:15672/#/queues/%2F/work). Watch the **Consumers** section and **Unacked** count as you start multiple workers in the live coding section below.

## live coding

### elixir

Open **two** terminal windows. In each:

```bash
cd elixir/rabbitmq-katas
iex -S mix
```

**Terminal 1 — Producer:**

```elixir
{:ok, conn} = AMQP.Connection.open("amqp://guest:guest@localhost:5672")
{:ok, chan} = AMQP.Channel.open(conn)

AMQP.Queue.declare(chan, "work", durable: true)

# publish 20 tasks with varying "difficulty" (dots = seconds of work)
for i <- 1..20 do
  dots = String.duplicate(".", rem(i, 5) + 1)
  body = "task-#{i}#{dots}"
  AMQP.Basic.publish(chan, "", "work", body,
    persistent: true  # delivery_mode: 2
  )
  IO.puts("Sent: #{body}")
end

IO.puts("All tasks published.")
```

**Terminal 2 — Worker (manual ack, prefetch=1):**

```elixir
{:ok, conn} = AMQP.Connection.open("amqp://guest:guest@localhost:5672")
{:ok, chan} = AMQP.Channel.open(conn)

AMQP.Queue.declare(chan, "work", durable: true)

# set prefetch to 1 — fair dispatch
:ok = AMQP.Basic.qos(chan, prefetch_count: 1)

# consume with manual ack
{:ok, _tag} = AMQP.Basic.consume(chan, "work")

defmodule Worker do
  def loop(chan) do
    receive do
      {:basic_deliver, payload, %{delivery_tag: tag, redelivered: redelivered}} ->
        # simulate work — count the dots
        seconds = payload |> String.graphemes() |> Enum.count(&(&1 == "."))
        IO.puts("[worker] Received: #{payload} (redelivered: #{redelivered})")
        :timer.sleep(seconds * 1000)
        IO.puts("[worker] Done: #{payload}")
        AMQP.Basic.ack(chan, tag)
        loop(chan)

      {:basic_consume_ok, _} ->
        IO.puts("[worker] Consumer registered, waiting for tasks...")
        loop(chan)
    end
  end
end

Worker.loop(chan)
```

Open a **third** terminal and start a second worker with identical code. Watch both terminals — tasks are distributed fairly (one at a time to whichever worker is free).

### node.js

**producer.js:**

```javascript
const amqplib = require("amqplib");

async function produce() {
  const conn = await amqplib.connect("amqp://guest:guest@localhost:5672");
  const ch = await conn.createChannel();

  await ch.assertQueue("work", { durable: true });

  for (let i = 1; i <= 20; i++) {
    const dots = ".".repeat((i % 5) + 1);
    const body = `task-${i}${dots}`;
    ch.sendToQueue("work", Buffer.from(body), { persistent: true });
    console.log(`Sent: ${body}`);
  }

  console.log("All tasks published.");
  setTimeout(() => conn.close(), 500);
}

produce();
```

**worker.js** (run in two separate terminals):

```javascript
const amqplib = require("amqplib");

async function work() {
  const conn = await amqplib.connect("amqp://guest:guest@localhost:5672");
  const ch = await conn.createChannel();

  await ch.assertQueue("work", { durable: true });

  // fair dispatch — 1 unacked message at a time
  ch.prefetch(1);

  console.log("[worker] Waiting for tasks...");

  ch.consume("work", (msg) => {
    if (!msg) return;

    const body = msg.content.toString();
    const dots = (body.match(/\./g) || []).length;
    const redelivered = msg.fields.redelivered;

    console.log(`[worker] Received: ${body} (redelivered: ${redelivered})`);

    // simulate work
    setTimeout(() => {
      console.log(`[worker] Done: ${body}`);
      ch.ack(msg);
    }, dots * 1000);
  });
}

work();
```

### python

**producer.py:**

```python
import pika

connection = pika.BlockingConnection(
    pika.ConnectionParameters(host="localhost", port=5672,
                              credentials=pika.PlainCredentials("guest", "guest"))
)
channel = connection.channel()
channel.queue_declare(queue="work", durable=True)

for i in range(1, 21):
    dots = "." * ((i % 5) + 1)
    body = f"task-{i}{dots}"
    channel.basic_publish(
        exchange="",
        routing_key="work",
        body=body,
        properties=pika.BasicProperties(delivery_mode=2),  # persistent
    )
    print(f"Sent: {body}")

print("All tasks published.")
connection.close()
```

**worker.py** (run in two separate terminals):

```python
import pika
import time

connection = pika.BlockingConnection(
    pika.ConnectionParameters(host="localhost", port=5672,
                              credentials=pika.PlainCredentials("guest", "guest"))
)
channel = connection.channel()
channel.queue_declare(queue="work", durable=True)

# fair dispatch — 1 unacked message at a time
channel.basic_qos(prefetch_count=1)

def on_message(ch, method, properties, body):
    body_str = body.decode()
    dots = body_str.count(".")
    redelivered = method.redelivered
    print(f"[worker] Received: {body_str} (redelivered: {redelivered})")
    time.sleep(dots)  # simulate work
    print(f"[worker] Done: {body_str}")
    ch.basic_ack(delivery_tag=method.delivery_tag)

channel.basic_consume(queue="work", on_message_callback=on_message)
print("[worker] Waiting for tasks...")
channel.start_consuming()
```

## validation

While the workers are running:

```bash
# watch queue depth decrease and consumers increase
watch -n 1 'docker compose exec rabbitmq rabbitmqctl list_queues name messages_ready messages_unacknowledged consumers'

# expected while workers are busy:
# work   <decreasing>   1-2 (one per active worker)   2

# after all tasks are processed:
# work   0   0   2

# check consumer details
docker compose exec rabbitmq rabbitmqctl list_consumers queue_name channel_pid consumer_tag prefetch_count ack_required
```

In the management UI, watch the queue's **Message rates** chart — you should see a deliver rate and an ack rate. The unacked count should hover at the prefetch count (1 per worker).

### test crash recovery

1. Start the producer and two workers (manual ack, prefetch=1).
2. While tasks are being processed, kill one worker with Ctrl+C mid-task.
3. Watch the killed worker's unacked message get redelivered to the surviving worker.
4. Verify with `rabbitmqctl list_queues name messages_ready messages_unacknowledged`.

## failure modes and tradeoffs

| failure | symptom | mitigation |
|---------|---------|------------|
| auto-ack with crash | message lost permanently | use manual ack for any task that matters |
| forgot to ack | unacked messages pile up, consumer hits prefetch limit and stalls | set an alarm on unacked count; add ack timeout (RabbitMQ 3.12+ has `consumer_timeout`) |
| prefetch too high (e.g., 1000) | one slow consumer hoards messages, others sit idle | start with prefetch 1–10, tune based on task duration and throughput needs |
| prefetch too low (1) with fast tasks | each message requires a round-trip ack before the next delivery — throughput bottleneck | increase prefetch to batch deliveries; 10–50 is a good starting range for sub-second tasks |
| redelivery loop (poison message) | message is delivered, crashes the consumer, requeued, delivered again, crashes again... | track the `redelivered` flag; after N redeliveries, reject without requeue (send to dead-letter exchange — exercise 11) |
| all consumers disconnect | messages accumulate in the queue until consumers return | set `x-message-ttl` or `x-max-length` to bound queue growth; alert on consumer count = 0 |

> **Caution**: Auto-ack (`no_ack: true`) means the broker removes the message from the queue the instant it is sent over the wire to the consumer. If the consumer process crashes before it finishes processing, that message is gone. Use auto-ack only for messages you can afford to lose (e.g., metrics, non-critical logs).

> **Tip**: `prefetch_count` controls how many unacked messages a consumer can hold. It is the single most important tuning knob for work queues. A value of 1 gives perfect fairness but limits throughput. A value of 250 gives high throughput but risks uneven distribution. Profile your workload and adjust.

> **Note**: Prefetch too high means uneven distribution — a slow consumer accumulates a backlog while fast consumers have nothing to do. Prefetch too low means underutilization — the consumer finishes processing before the next message arrives over the network. The sweet spot depends on your task duration and network latency.

## stretch goal

1. **Benchmark prefetch values**: publish 1000 short tasks (sleep 10ms each). Run 3 workers with `prefetch_count=1`, then again with `prefetch_count=50`. Measure total completion time. You should see significantly better throughput with higher prefetch.

2. **Simulate a poison message**: publish a task with a special payload (e.g., `"POISON"`). In your worker, if the payload is `"POISON"`, reject it:

```elixir
# Elixir
AMQP.Basic.reject(chan, tag, requeue: false)
```

```javascript
// Node.js
ch.reject(msg, false); // false = do not requeue
```

```python
# Python
ch.basic_reject(delivery_tag=method.delivery_tag, requeue=False)
```

Watch the message disappear (it is discarded since there is no dead-letter exchange configured yet — that comes in exercise 11).

3. **Observe round-robin vs fair dispatch**: run two workers, one with `prefetch_count=0` (unlimited, the default) and publish 20 tasks. Notice that both workers get exactly 10 tasks regardless of processing speed. Now set `prefetch_count=1` on both and repeat — the fast worker processes more tasks than the slow one.
