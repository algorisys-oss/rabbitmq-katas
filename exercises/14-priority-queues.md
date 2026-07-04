# 14 — priority queues

[Previous: 13 — alternate exchanges](13-alternate-exchanges.md) | [Next: 15 — persistence and durability](15-persistence-and-durability.md)

## objective

Configure priority queues so that high-priority messages are delivered to consumers before lower-priority ones when a backlog exists, and understand the resource tradeoffs that come with priority support.

## technical explanation

RabbitMQ supports message priority via the `x-max-priority` argument on queue declaration. When a queue is declared with this argument, it becomes a priority queue that internally maintains **separate sub-queues** for each priority level.

### how it works

```
Producer publishes with priority: 5
                                    ┌─────────────────────────┐
                                    │   priority-queue         │
                                    │                         │
                                    │  [priority 5] ●●●       │  ← delivered first
                                    │  [priority 4]           │
                                    │  [priority 3] ●         │
                                    │  [priority 2]           │
                                    │  [priority 1] ●●●●●●    │  ← delivered last
                                    │  [priority 0] ●●        │
                                    └─────────────────────────┘
                                                │
                                          Consumer gets
                                        highest priority first
```

### key configuration

| setting | detail |
|---------|--------|
| `x-max-priority` | integer 1-255 (recommended: 1-10, ideally 1-5) |
| message `priority` property | integer 0 to `x-max-priority` (0 = lowest, default) |
| messages with priority > max | clamped to `x-max-priority` |
| messages with no priority | treated as priority 0 |

### when priority matters

Priority only affects delivery order when **messages are waiting in the queue** (i.e., there is a backlog). If consumers keep up with the publish rate and the queue is always near-empty, all messages are delivered immediately regardless of priority — there is nothing to reorder.

```
Backlog exists:    priority matters ✓
Queue always empty: priority has no effect ✗
```

> **Caution:** priority queues use more CPU and memory than regular queues. Each priority level is a separate internal sub-queue with its own data structures. A queue with `x-max-priority: 255` creates 256 sub-queues. This is almost never what you want.

> **Tip:** use at most 5 priority levels. The overhead grows linearly with the number of levels, but the practical benefit of fine-grained priority diminishes rapidly. Most systems only need 3 levels: low (1), normal (3), high (5).

> **Note:** if all consumers keep up with the message rate, priority has no effect. Priority only matters when there is a backlog of messages waiting to be delivered. Design your system so that priority is a **best-effort optimization**, not a correctness guarantee.

### priority and prefetch

Consumer prefetch (`basic.qos`) interacts with priority. If a consumer has a large prefetch (e.g., 250), RabbitMQ may pre-deliver many low-priority messages before a high-priority message arrives. Use a low prefetch count (1-10) to allow the broker to make better priority decisions.

## getting started

### rabbitmqctl

```bash
# list queues with arguments to see x-max-priority
docker compose exec rabbitmq rabbitmqctl list_queues name arguments messages --formatter pretty_table

# check queue memory usage (priority queues use more)
docker compose exec rabbitmq rabbitmqctl list_queues name memory messages --formatter pretty_table
```

### management API

```bash
# create a priority queue with max priority 5
curl -u guest:guest -X PUT http://localhost:15672/api/queues/%2f/priority-queue \
  -H "content-type: application/json" \
  -d '{"durable": true, "arguments": {"x-max-priority": 5}}'

# publish messages with different priorities
for priority in 1 3 5 2 4; do
  curl -u guest:guest -X POST http://localhost:15672/api/exchanges/%2f/amq.default/publish \
    -H "content-type: application/json" \
    -d "{
      \"properties\": {\"priority\": $priority},
      \"routing_key\": \"priority-queue\",
      \"payload\": \"message with priority $priority\",
      \"payload_encoding\": \"string\"
    }"
done

# peek at messages (should be ordered by priority, highest first)
curl -s -u guest:guest -X POST http://localhost:15672/api/queues/%2f/priority-queue/get \
  -H "content-type: application/json" \
  -d '{"count": 10, "ackmode": "ack_requeue_true", "encoding": "auto"}' \
  | python3 -c "
import sys, json
for msg in json.load(sys.stdin):
    print(f'priority {msg[\"properties\"][\"priority\"]}: {msg[\"payload\"]}')
"

# check memory usage
curl -s -u guest:guest http://localhost:15672/api/queues/%2f/priority-queue \
  | python3 -c "import sys,json; q=json.load(sys.stdin); print(f'memory: {q[\"memory\"]} bytes, messages: {q[\"messages\"]}')"
```

### management UI

1. Open http://localhost:15672, go to **Queues**, and click `priority-queue`.
2. Under **Arguments**, verify `x-max-priority: 5`.
3. Use **Publish message** to send messages with different priorities.
4. Use **Get messages** to observe delivery order.

## live coding

### elixir (amqp library)

```bash
cd elixir/rabbitmq-katas
iex -S mix
```

```elixir
{:ok, conn} = AMQP.Connection.open("amqp://guest:guest@localhost:5672")
{:ok, chan} = AMQP.Channel.open(conn)

# ── declare a priority queue ──
AMQP.Queue.declare(chan, "priority-queue", durable: true,
  arguments: [{"x-max-priority", :signedint, 5}]
)

# ── publish messages with mixed priorities ──
messages = [
  {"low-priority-1", 1},
  {"normal-priority-1", 3},
  {"high-priority-1", 5},
  {"low-priority-2", 1},
  {"high-priority-2", 5},
  {"normal-priority-2", 3},
  {"no-priority", 0},
]

for {body, priority} <- messages do
  AMQP.Basic.publish(chan, "", "priority-queue", body, priority: priority)
  IO.puts("published '#{body}' with priority #{priority}")
end

# small delay to let broker sort
Process.sleep(500)

# ── consume and observe order ──
IO.puts("\nconsuming (expect highest priority first):")
defmodule PriorityDrain do
  def drain(chan, queue, n \\ 1) do
    case AMQP.Basic.get(chan, queue, no_ack: true) do
      {:ok, body, %{priority: priority}} ->
        IO.puts("  #{n}. [priority #{priority}] #{body}")
        drain(chan, queue, n + 1)
      {:empty, _} ->
        IO.puts("  (queue empty)")
    end
  end
end

PriorityDrain.drain(chan, "priority-queue")

# ── demonstrate: priority has no effect when queue is empty ──
IO.puts("\n--- priority with active consumer (no backlog) ---")

# set prefetch to 1 for best priority behavior
AMQP.Basic.qos(chan, prefetch_count: 1)

{:ok, _tag} = AMQP.Basic.consume(chan, "priority-queue", nil, no_ack: false)

# publish messages while consumer is active
for {body, priority} <- messages do
  AMQP.Basic.publish(chan, "", "priority-queue", body, priority: priority)
end

# consume all messages
defmodule ActiveConsumer do
  def receive_all(chan, acc \\ []) do
    receive do
      {:basic_deliver, payload, %{delivery_tag: tag, priority: priority}} ->
        AMQP.Basic.ack(chan, tag)
        IO.puts("  received [priority #{priority}] #{payload}")
        receive_all(chan, [{priority, payload} | acc])
      {:basic_consume_ok, _} ->
        receive_all(chan, acc)
    after
      2_000 ->
        IO.puts("  (no more messages)")
        IO.puts("  note: order may NOT be by priority since queue was mostly empty")
        acc
    end
  end
end

ActiveConsumer.receive_all(chan)

# ── compare memory usage ──
{:ok, %{message_count: _} = info} = AMQP.Queue.status(chan, "priority-queue")
IO.puts("\npriority queue status: #{inspect(info)}")

# create a normal queue for comparison
AMQP.Queue.declare(chan, "normal-queue", durable: true)
for {body, _priority} <- messages do
  AMQP.Basic.publish(chan, "", "normal-queue", body)
end
{:ok, normal_info} = AMQP.Queue.status(chan, "normal-queue")
IO.puts("normal queue status: #{inspect(normal_info)}")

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

  // declare a priority queue
  await chan.assertQueue("priority-queue", {
    durable: true,
    arguments: { "x-max-priority": 5 },
  });

  // publish messages with mixed priorities
  const messages: [string, number][] = [
    ["low-priority-1", 1],
    ["normal-priority-1", 3],
    ["high-priority-1", 5],
    ["low-priority-2", 1],
    ["high-priority-2", 5],
    ["normal-priority-2", 3],
    ["no-priority", 0],
  ];

  for (const [body, priority] of messages) {
    chan.sendToQueue("priority-queue", Buffer.from(body), { priority });
    console.log(`published '${body}' with priority ${priority}`);
  }

  // small delay to let broker sort
  await new Promise((r) => setTimeout(r, 500));

  // consume and observe order
  console.log("\nconsuming (expect highest priority first):");
  let n = 1;
  let msg;
  while ((msg = await chan.get("priority-queue", { noAck: true }))) {
    const priority = msg.properties.priority ?? 0;
    console.log(`  ${n}. [priority ${priority}] ${msg.content.toString()}`);
    n++;
  }
  console.log("  (queue empty)");

  // demonstrate prefetch interaction
  console.log("\n--- prefetch interaction ---");
  await chan.prefetch(1); // low prefetch = better priority ordering

  // fill the queue again
  for (const [body, priority] of messages) {
    chan.sendToQueue("priority-queue", Buffer.from(body), { priority });
  }

  await new Promise((r) => setTimeout(r, 500));

  // consume with callback
  let received: string[] = [];
  await chan.consume(
    "priority-queue",
    (msg) => {
      if (!msg) return;
      const priority = msg.properties.priority ?? 0;
      const body = msg.content.toString();
      received.push(`[priority ${priority}] ${body}`);
      console.log(`  received: [priority ${priority}] ${body}`);
      chan.ack(msg);
    },
    { noAck: false }
  );

  await new Promise((r) => setTimeout(r, 3000));
  console.log(`\ntotal received: ${received.length}`);

  // compare memory usage via management API
  const fetch = globalThis.fetch;
  const headers = {
    Authorization: "Basic " + Buffer.from("guest:guest").toString("base64"),
  };

  const pqRes = await fetch(
    "http://localhost:15672/api/queues/%2f/priority-queue",
    { headers }
  );
  const pqData = await pqRes.json();
  console.log(`\npriority-queue memory: ${pqData.memory} bytes`);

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
import time

conn = pika.BlockingConnection(
    pika.ConnectionParameters("localhost", 5672, "/",
        pika.PlainCredentials("guest", "guest"))
)
chan = conn.channel()

# declare a priority queue
chan.queue_declare(
    queue="priority-queue",
    durable=True,
    arguments={"x-max-priority": 5},
)

# publish messages with mixed priorities
messages = [
    ("low-priority-1", 1),
    ("normal-priority-1", 3),
    ("high-priority-1", 5),
    ("low-priority-2", 1),
    ("high-priority-2", 5),
    ("normal-priority-2", 3),
    ("no-priority", 0),
]

for body, priority in messages:
    chan.basic_publish(
        exchange="",
        routing_key="priority-queue",
        body=body,
        properties=pika.BasicProperties(priority=priority),
    )
    print(f"published '{body}' with priority {priority}")

time.sleep(0.5)

# consume and observe order
print("\nconsuming (expect highest priority first):")
n = 1
while True:
    method, properties, body = chan.basic_get(queue="priority-queue", auto_ack=True)
    if method is None:
        print("  (queue empty)")
        break
    print(f"  {n}. [priority {properties.priority}] {body.decode()}")
    n += 1

# demonstrate: fill queue then consume with active consumer
print("\n--- with active consumer and prefetch=1 ---")
chan.basic_qos(prefetch_count=1)

# fill the queue
for body, priority in messages:
    chan.basic_publish(
        exchange="",
        routing_key="priority-queue",
        body=body,
        properties=pika.BasicProperties(priority=priority),
    )

time.sleep(0.5)

received = []

def on_message(ch, method, properties, body):
    priority = properties.priority or 0
    decoded = body.decode()
    received.append((priority, decoded))
    print(f"  received: [priority {priority}] {decoded}")
    ch.basic_ack(delivery_tag=method.delivery_tag)
    if len(received) >= len(messages):
        ch.stop_consuming()

chan.basic_consume(queue="priority-queue", on_message_callback=on_message, auto_ack=False)
chan.start_consuming()

print(f"\ntotal received: {len(received)}")

# check if priority ordering held
priorities = [p for p, _ in received]
is_sorted = all(priorities[i] >= priorities[i + 1] for i in range(len(priorities) - 1))
print(f"delivered in priority order: {is_sorted}")

conn.close()
```

## validation

1. **Priority ordering under backlog.** Publish messages with priorities 0-5, wait for them to accumulate, then consume. Messages should arrive in descending priority order (5, 5, 3, 3, 1, 1, 0).

2. **Priority has no effect without backlog.** With an active consumer and low message rate, messages arrive in publish order regardless of priority.

3. **Prefetch affects priority behavior.** With `prefetch_count: 1`, the broker makes better priority decisions than with a large prefetch.

4. **Priority clamping.** Publish a message with `priority: 100` to a queue with `x-max-priority: 5`. The message should be treated as priority 5.

```bash
# verify queue has priority support
curl -s -u guest:guest http://localhost:15672/api/queues/%2f/priority-queue \
  | python3 -c "
import sys, json
q = json.load(sys.stdin)
args = q.get('arguments', {})
print(f'x-max-priority: {args.get(\"x-max-priority\", \"not set\")}')
print(f'memory: {q[\"memory\"]} bytes')
print(f'messages: {q[\"messages\"]}')
"
```

## failure modes and tradeoffs

| failure mode | consequence | mitigation |
|-------------|-------------|------------|
| too many priority levels (e.g., 255) | high memory and CPU overhead — each level is a separate internal sub-queue | use 5 or fewer levels |
| large prefetch count | broker pre-delivers low-priority messages; high-priority messages wait | use `prefetch_count: 1` or a small value for priority-sensitive consumers |
| no backlog (consumers keep up) | priority has zero effect — messages are delivered immediately in arrival order | accept this as expected behavior; priority is a backlog optimization |
| mixing priority and non-priority queues | non-priority queue treats all `priority` properties as 0 | ensure the queue is declared with `x-max-priority` if you need ordering |
| priority queue declared without x-max-priority, then redeclared with it | `PRECONDITION_FAILED` — arguments are immutable | delete and recreate the queue |
| priority + TTL interaction | high-priority messages may expire if stuck behind a large backlog | combine with DLX to capture expired high-priority messages |

## alternative: separate queues per priority tier

A priority queue **reorders** messages; it does not **isolate** them. If high-priority messages keep arriving fast enough, low-priority messages can starve indefinitely — and conversely, if you need a *guarantee* that urgent work is never blocked behind bulk work, best-effort reordering may not be strong enough.

The alternative is one queue per tier with dedicated consumers:

```
                        ┌──────────────┐
        priority: high  │  tasks.high   │ ←── 3 dedicated consumers
Producer ─── routing ──▶├──────────────┤
        priority: low   │  tasks.low    │ ←── 1 dedicated consumer
                        └──────────────┘
```

Route by publishing to a direct exchange with the tier as the routing key (`tasks.high`, `tasks.low`) — no `x-max-priority` needed on either queue.

### when to choose which

| concern | priority queue | separate queues per tier |
|---------|----------------|--------------------------|
| ordering guarantee | best-effort, only under backlog | none across tiers — each tier is independent |
| starvation | low priority can starve under sustained high-priority load | never — each tier has its own consumers |
| throughput isolation | shared consumers; a slow high-priority task delays everything | tiers scale independently (e.g., 3 consumers on high, 1 on low) |
| resource overhead | one sub-queue per priority level | one full queue per tier (usually fewer tiers than levels) |
| operational visibility | one queue; per-level depth not visible in UI | per-tier depth, rates, and alarms visible per queue |
| producer complexity | set `priority` property | choose routing key |
| number of tiers | works up to ~5 levels | practical for 2-3 tiers |

**Rule of thumb:** use a priority queue when priority is a *nice-to-have optimization* over a shared worker pool (expedite VIP jobs when there's a backlog). Use separate queues when priority is a *correctness or SLA requirement* (urgent work must never wait behind bulk work), or when tiers need independent scaling and monitoring.

> **Tip:** the two compose. A common production shape is two queues — `tasks.urgent` and `tasks.bulk` — where `tasks.urgent` is additionally declared with `x-max-priority: 5` for fine-grained ordering within the urgent tier.

> **Note:** to mitigate starvation without splitting queues, some teams run **weighted consumers**: consumers subscribe to both tiers but with more consumers (or higher prefetch) on the high tier. This trades isolation for simpler topology. See exercise [21 — real-world patterns](21-real-world-patterns.md) for this pattern applied to a notification system.

## stretch goal

Build a **task scheduler** with 3 priority levels:

1. Declare a `tasks` priority queue with `x-max-priority: 5`.
2. Write a producer that generates tasks with priorities: **critical** (5), **normal** (3), **background** (1).
3. Write a consumer with `prefetch_count: 1` that simulates work by sleeping for 1 second per task.
4. Flood the queue with 20 background tasks, then publish 5 critical tasks.
5. Observe that the consumer processes the critical tasks before the remaining background tasks.
6. Experiment: change prefetch to 20 and observe how priority ordering degrades.
