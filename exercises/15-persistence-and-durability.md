# 15 — persistence and durability

[Previous: 14 — priority queues](14-priority-queues.md) | [Next: 16 — reliability under failure](16-reliability-under-failure.md)

## objective

Understand and configure the three layers of RabbitMQ durability — durable queues, persistent messages, and publisher confirms — so that messages survive broker restarts, and learn when lazy queues help with large backlogs.

## technical explanation

Durability in RabbitMQ is not a single switch. It is a **chain of three guarantees**, and breaking any one link means messages can be lost on restart.

### the durability chain

```
Publisher ──publish──→ Exchange ──route──→ Queue ──deliver──→ Consumer

   [1] persistent message          [2] durable queue        [3] publisher confirm
   (delivery_mode = 2)             (durable: true)          (confirm-select mode)
```

| layer | what it does | what happens without it |
|-------|-------------|------------------------|
| **durable queue** | queue metadata survives broker restart | queue disappears on restart — all messages lost |
| **persistent message** | message is written to disk | message exists only in memory — lost on restart |
| **publisher confirm** | broker acknowledges it has persisted the message to disk | publisher has no guarantee the message was actually written |

> **Caution:** durable queue + persistent message + publisher confirm = the full durability guarantee. Missing any one breaks the chain. A persistent message in a non-durable queue is lost when the queue disappears. A durable queue with transient messages loses those messages on restart. Without publisher confirms, you have no proof the broker actually wrote anything to disk.

### persistent messages

Set `delivery_mode: 2` (or the equivalent `persistent: true` flag in client libraries) when publishing:

```
delivery_mode: 1  →  transient (memory only, lost on restart)
delivery_mode: 2  →  persistent (written to disk)
```

The broker writes persistent messages to a write-ahead log and periodically fsyncs to disk. The message remains in memory for fast delivery but is recoverable from disk after a crash.

### publisher confirms

In confirm mode, the broker sends a `basic.ack` back to the publisher after:

1. The message has been routed to all matching queues.
2. For **durable queues with persistent messages**: the message has been written to disk (fsync'd).
3. For **mirrored/quorum queues**: the message has been replicated to the required number of nodes.

Until you receive the confirm, the message is not guaranteed to be safe.

### lazy queues

By default, RabbitMQ tries to keep messages in memory for fast delivery. **Lazy queues** (`x-queue-mode: lazy`) change this behavior:

- Messages are written to disk as soon as they are received.
- Messages are only loaded into memory when a consumer requests them.
- Dramatically reduces memory usage for large backlogs.
- Adds latency for consumers (disk read on every delivery).

```
Normal queue:  publish → memory (+ disk if persistent) → deliver from memory
Lazy queue:    publish → disk immediately → deliver from disk (loaded on demand)
```

> **Tip:** lazy queues are excellent for large backlogs (millions of messages) where consumers may be slow or offline. They prevent the broker from running out of memory and triggering flow control or memory alarms.

> **Note:** transient messages (`delivery_mode: 1`) in a durable queue are still lost on restart. The queue survives, but the messages do not. If you see messages disappearing after a restart despite having a durable queue, check `delivery_mode`.

### fsync behavior

RabbitMQ batches disk writes for performance. It does not fsync after every individual message. Instead, it fsyncs:

- Periodically (every few hundred milliseconds).
- When a publisher confirm needs to be sent.
- When the write-ahead log reaches a certain size.

This means there is a small window (typically < 200ms) where a persistent message has been accepted but not yet fsynced. A hard power failure during this window could lose the message. Publisher confirms close this gap — the confirm is only sent **after** the fsync.

## getting started

### rabbitmqctl

```bash
# list queues with durability info
docker compose exec rabbitmq rabbitmqctl list_queues name durable messages --formatter pretty_table

# check disk free space and memory usage
docker compose exec rabbitmq rabbitmqctl status | grep -A5 "disk_free\|mem_used"

# force a broker restart to test durability
docker compose restart rabbitmq

# after restart, check which queues survived
docker compose exec rabbitmq rabbitmqctl list_queues name durable messages --formatter pretty_table

# check if a queue is in lazy mode
docker compose exec rabbitmq rabbitmqctl list_queues name arguments --formatter pretty_table
```

### management API

```bash
# create a durable queue
curl -u guest:guest -X PUT http://localhost:15672/api/queues/%2f/durable-queue \
  -H "content-type: application/json" \
  -d '{"durable": true}'

# create a non-durable (transient) queue
curl -u guest:guest -X PUT http://localhost:15672/api/queues/%2f/transient-queue \
  -H "content-type: application/json" \
  -d '{"durable": false}'

# create a lazy queue
curl -u guest:guest -X PUT http://localhost:15672/api/queues/%2f/lazy-queue \
  -H "content-type: application/json" \
  -d '{"durable": true, "arguments": {"x-queue-mode": "lazy"}}'

# publish a persistent message
curl -u guest:guest -X POST http://localhost:15672/api/exchanges/%2f/amq.default/publish \
  -H "content-type: application/json" \
  -d '{
    "properties": {"delivery_mode": 2},
    "routing_key": "durable-queue",
    "payload": "I will survive a restart",
    "payload_encoding": "string"
  }'

# publish a transient message to the same durable queue
curl -u guest:guest -X POST http://localhost:15672/api/exchanges/%2f/amq.default/publish \
  -H "content-type: application/json" \
  -d '{
    "properties": {"delivery_mode": 1},
    "routing_key": "durable-queue",
    "payload": "I will NOT survive a restart",
    "payload_encoding": "string"
  }'

# check message counts before restart
curl -s -u guest:guest http://localhost:15672/api/queues/%2f/durable-queue \
  | python3 -c "import sys,json; q=json.load(sys.stdin); print(f'messages: {q[\"messages\"]}, durable: {q[\"durable\"]}')"

# restart the broker
docker compose restart rabbitmq
sleep 5

# check message counts after restart
curl -s -u guest:guest http://localhost:15672/api/queues/%2f/durable-queue \
  | python3 -c "import sys,json; q=json.load(sys.stdin); print(f'messages after restart: {q[\"messages\"]}')"
# should be 1 (only the persistent message survived)

# check if transient-queue still exists
curl -s -o /dev/null -w "%{http_code}" -u guest:guest \
  http://localhost:15672/api/queues/%2f/transient-queue
# should be 404 (queue gone)
```

### management UI

1. Open http://localhost:15672 and go to the **Queues** tab.
2. Note the **D** (durable) flag next to queue names.
3. Check the **Arguments** column for `x-queue-mode: lazy`.
4. Restart the broker and refresh — non-durable queues should disappear.

## live coding

### elixir (amqp library)

```bash
cd elixir/rabbitmq-katas
iex -S mix
```

```elixir
{:ok, conn} = AMQP.Connection.open("amqp://guest:guest@localhost:5672")
{:ok, chan} = AMQP.Channel.open(conn)

# ── durable vs non-durable queues ──
AMQP.Queue.declare(chan, "durable-queue", durable: true)
AMQP.Queue.declare(chan, "transient-queue", durable: false)
IO.puts("declared durable-queue (durable: true) and transient-queue (durable: false)")

# ── persistent vs transient messages ──
# persistent message in durable queue (survives restart)
AMQP.Basic.publish(chan, "", "durable-queue", "persistent-message",
  persistent: true,      # delivery_mode: 2
  content_type: "text/plain"
)

# transient message in durable queue (lost on restart!)
AMQP.Basic.publish(chan, "", "durable-queue", "transient-message",
  persistent: false,     # delivery_mode: 1
  content_type: "text/plain"
)

IO.puts("published 1 persistent + 1 transient message to durable-queue")

{:ok, %{message_count: count}} = AMQP.Queue.status(chan, "durable-queue")
IO.puts("messages before restart: #{count}")

# ── publisher confirms ──
:ok = AMQP.Confirm.select(chan)

# register a confirm handler
AMQP.Confirm.register_handler(chan, self())

AMQP.Basic.publish(chan, "", "durable-queue", "confirmed-message",
  persistent: true
)

# wait for the confirm
receive do
  {:basic_ack, seq_no, multiple} ->
    IO.puts("confirmed! seq_no=#{seq_no}, multiple=#{multiple}")
    IO.puts("  -> broker has written this message to disk")
after
  5_000 ->
    IO.puts("no confirm received within 5 seconds (problem!)")
end

# synchronous alternative: wait_for_confirms
AMQP.Basic.publish(chan, "", "durable-queue", "another-confirmed",
  persistent: true
)
case AMQP.Confirm.wait_for_confirms(chan, 5_000) do
  true -> IO.puts("all confirms received (synchronous wait)")
  :timeout -> IO.puts("timeout waiting for confirms")
end

# ── lazy queue ──
AMQP.Queue.declare(chan, "lazy-queue", durable: true,
  arguments: [{"x-queue-mode", :longstr, "lazy"}]
)
IO.puts("\ndeclared lazy-queue (x-queue-mode: lazy)")

# publish a batch of messages to compare behavior
for i <- 1..1000 do
  AMQP.Basic.publish(chan, "", "lazy-queue", "lazy-message-#{i}",
    persistent: true
  )
end
IO.puts("published 1000 messages to lazy-queue (written to disk immediately)")

# also publish to a normal queue for comparison
AMQP.Queue.declare(chan, "normal-queue", durable: true)
for i <- 1..1000 do
  AMQP.Basic.publish(chan, "", "normal-queue", "normal-message-#{i}",
    persistent: true
  )
end
IO.puts("published 1000 messages to normal-queue (kept in memory)")

# ── now restart the broker and reconnect ──
IO.puts("""
\n--- RESTART TEST ---
Run in another terminal:
  docker compose restart rabbitmq
  sleep 5

Then reconnect and check:
""")

# after restart, reconnect and verify:
# {:ok, conn2} = AMQP.Connection.open("amqp://guest:guest@localhost:5672")
# {:ok, chan2} = AMQP.Channel.open(conn2)
#
# {:ok, %{message_count: durable_count}} = AMQP.Queue.status(chan2, "durable-queue")
# IO.puts("durable-queue after restart: #{durable_count} messages")
# # should be 3 (only persistent messages survived)
#
# # transient-queue should be gone
# try do
#   AMQP.Queue.status(chan2, "transient-queue")
# rescue
#   _ -> IO.puts("transient-queue is gone (expected)")
# end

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

  // ── durable vs non-durable queues ──
  const chan = await conn.createChannel();
  await chan.assertQueue("durable-queue", { durable: true });
  await chan.assertQueue("transient-queue", { durable: false });
  console.log("declared durable-queue and transient-queue");

  // ── persistent vs transient messages ──
  chan.sendToQueue("durable-queue", Buffer.from("persistent-message"), {
    persistent: true, // delivery_mode: 2
  });
  chan.sendToQueue("durable-queue", Buffer.from("transient-message"), {
    persistent: false, // delivery_mode: 1
  });
  console.log("published 1 persistent + 1 transient message to durable-queue");

  let info = await chan.checkQueue("durable-queue");
  console.log(`messages before restart: ${info.messageCount}`);

  // ── publisher confirms ──
  const confirmChan = await conn.createConfirmChannel();

  // publish with confirmation callback
  await new Promise<void>((resolve, reject) => {
    confirmChan.sendToQueue(
      "durable-queue",
      Buffer.from("confirmed-message"),
      { persistent: true },
      (err) => {
        if (err) {
          console.log(`confirm failed: ${err.message}`);
          reject(err);
        } else {
          console.log("confirmed! broker has written this message to disk");
          resolve();
        }
      }
    );
  });

  // waitForConfirms — waits for all outstanding confirms
  confirmChan.sendToQueue(
    "durable-queue",
    Buffer.from("another-confirmed"),
    { persistent: true }
  );
  await confirmChan.waitForConfirms();
  console.log("all confirms received (waitForConfirms)");

  // ── lazy queue ──
  await chan.assertQueue("lazy-queue", {
    durable: true,
    arguments: { "x-queue-mode": "lazy" },
  });
  console.log("\ndeclared lazy-queue (x-queue-mode: lazy)");

  // publish a batch to lazy queue
  for (let i = 1; i <= 1000; i++) {
    chan.sendToQueue("lazy-queue", Buffer.from(`lazy-message-${i}`), {
      persistent: true,
    });
  }
  console.log("published 1000 messages to lazy-queue");

  // publish to normal queue for comparison
  await chan.assertQueue("normal-queue", { durable: true });
  for (let i = 1; i <= 1000; i++) {
    chan.sendToQueue("normal-queue", Buffer.from(`normal-message-${i}`), {
      persistent: true,
    });
  }
  console.log("published 1000 messages to normal-queue");

  // check memory usage via management API
  const headers = {
    Authorization: "Basic " + Buffer.from("guest:guest").toString("base64"),
  };

  await new Promise((r) => setTimeout(r, 1000));

  for (const name of ["lazy-queue", "normal-queue"]) {
    const res = await fetch(
      `http://localhost:15672/api/queues/%2f/${name}`,
      { headers }
    );
    const data = await res.json();
    console.log(
      `${name}: memory=${data.memory} bytes, messages=${data.messages}`
    );
  }

  console.log(`
--- RESTART TEST ---
Run in another terminal:
  docker compose restart rabbitmq
  sleep 5

Then run verification script to check which messages survived.
`);

  await confirmChan.close();
  await chan.close();
  await conn.close();
}

main().catch(console.error);
```

#### verification after restart

```typescript
import amqplib from "amqplib";

async function verify() {
  const conn = await amqplib.connect("amqp://guest:guest@localhost:5672");
  const chan = await conn.createChannel();

  // durable-queue should exist with only persistent messages
  try {
    const info = await chan.checkQueue("durable-queue");
    console.log(
      `durable-queue after restart: ${info.messageCount} messages (transient ones are gone)`
    );
  } catch {
    console.log("durable-queue is gone (unexpected!)");
  }

  // transient-queue should be gone
  try {
    await chan.checkQueue("transient-queue");
    console.log("transient-queue still exists (unexpected!)");
  } catch {
    console.log("transient-queue is gone (expected)");
    // channel is now closed, reopen
  }

  await conn.close();
}

verify().catch(console.error);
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

# ── durable vs non-durable queues ──
chan.queue_declare(queue="durable-queue", durable=True)
chan.queue_declare(queue="transient-queue", durable=False)
print("declared durable-queue (durable=True) and transient-queue (durable=False)")

# ── persistent vs transient messages ──
chan.basic_publish(
    exchange="", routing_key="durable-queue",
    body="persistent-message",
    properties=pika.BasicProperties(delivery_mode=2),  # persistent
)
chan.basic_publish(
    exchange="", routing_key="durable-queue",
    body="transient-message",
    properties=pika.BasicProperties(delivery_mode=1),  # transient
)
print("published 1 persistent + 1 transient message to durable-queue")

res = chan.queue_declare(queue="durable-queue", passive=True)
print(f"messages before restart: {res.method.message_count}")

# ── publisher confirms ──
chan.confirm_delivery()
print("\nconfirm mode enabled")

# publish with confirmation (pika raises on nack in confirm mode)
try:
    chan.basic_publish(
        exchange="", routing_key="durable-queue",
        body="confirmed-message",
        properties=pika.BasicProperties(delivery_mode=2),
        mandatory=True,
    )
    print("confirmed! broker has written this message to disk")
except pika.exceptions.UnroutableError:
    print("message was returned (unroutable)")
except pika.exceptions.NackError:
    print("message was nacked by broker")

# ── lazy queue ──
chan.queue_declare(
    queue="lazy-queue",
    durable=True,
    arguments={"x-queue-mode": "lazy"},
)
print("\ndeclared lazy-queue (x-queue-mode: lazy)")

# publish a batch
for i in range(1, 1001):
    chan.basic_publish(
        exchange="", routing_key="lazy-queue",
        body=f"lazy-message-{i}",
        properties=pika.BasicProperties(delivery_mode=2),
    )
print("published 1000 messages to lazy-queue")

# normal queue for comparison
chan.queue_declare(queue="normal-queue", durable=True)
for i in range(1, 1001):
    chan.basic_publish(
        exchange="", routing_key="normal-queue",
        body=f"normal-message-{i}",
        properties=pika.BasicProperties(delivery_mode=2),
    )
print("published 1000 messages to normal-queue")

# check memory via management API
import urllib.request
import json
import base64

auth = base64.b64encode(b"guest:guest").decode()
headers_dict = {"Authorization": f"Basic {auth}"}

for name in ["lazy-queue", "normal-queue"]:
    req = urllib.request.Request(
        f"http://localhost:15672/api/queues/%2f/{name}",
        headers=headers_dict,
    )
    with urllib.request.urlopen(req) as resp:
        data = json.loads(resp.read())
        print(f"{name}: memory={data['memory']} bytes, messages={data['messages']}")

print("""
--- RESTART TEST ---
Run in another terminal:
  docker compose restart rabbitmq
  sleep 5

Then run the verification below.
""")

conn.close()
```

#### verification after restart

```python
import pika

conn = pika.BlockingConnection(
    pika.ConnectionParameters("localhost", 5672, "/",
        pika.PlainCredentials("guest", "guest"))
)
chan = conn.channel()

# durable-queue should exist with only persistent messages
try:
    res = chan.queue_declare(queue="durable-queue", passive=True)
    print(f"durable-queue after restart: {res.method.message_count} messages")
    print("  (transient messages are gone, only persistent ones survived)")
except pika.exceptions.ChannelClosedByBroker:
    print("durable-queue is gone (unexpected!)")
    chan = conn.channel()

# transient-queue should be gone
try:
    chan.queue_declare(queue="transient-queue", passive=True)
    print("transient-queue still exists (unexpected!)")
except pika.exceptions.ChannelClosedByBroker:
    print("transient-queue is gone (expected — it was not durable)")
    chan = conn.channel()

# lazy-queue should have all 1000 messages
try:
    res = chan.queue_declare(queue="lazy-queue", passive=True)
    print(f"lazy-queue after restart: {res.method.message_count} messages")
except pika.exceptions.ChannelClosedByBroker:
    print("lazy-queue is gone (unexpected!)")

conn.close()
```

## validation

1. **Durable queue survives restart.** After `docker compose restart rabbitmq`, the `durable-queue` should still exist.

2. **Non-durable queue is gone.** The `transient-queue` should return a 404 after restart.

3. **Only persistent messages survive.** The `durable-queue` should have fewer messages after restart — only those published with `delivery_mode: 2`.

4. **Publisher confirms work.** The confirm callback fires after publishing a persistent message to a durable queue. This proves the broker wrote it to disk.

5. **Lazy queue uses less memory.** Compare memory usage of `lazy-queue` vs `normal-queue` with the same number of messages. The lazy queue should use significantly less memory.

```bash
# before restart
curl -s -u guest:guest http://localhost:15672/api/queues/%2f \
  | python3 -c "
import sys, json
for q in json.load(sys.stdin):
    if q['name'] in ('durable-queue', 'transient-queue', 'lazy-queue', 'normal-queue'):
        print(f\"{q['name']}: {q['messages']} msgs, durable={q['durable']}, memory={q['memory']}B\")
"

# restart
docker compose restart rabbitmq && sleep 5

# after restart
curl -s -u guest:guest http://localhost:15672/api/queues/%2f \
  | python3 -c "
import sys, json
for q in json.load(sys.stdin):
    print(f\"{q['name']}: {q['messages']} msgs, durable={q['durable']}\")
"
```

## failure modes and tradeoffs

| failure mode | consequence | mitigation |
|-------------|-------------|------------|
| durable queue + transient messages | messages lost on restart despite queue surviving | always use `delivery_mode: 2` for important messages |
| persistent messages + non-durable queue | queue and all messages lost on restart | always pair persistent messages with durable queues |
| no publisher confirms | publisher cannot know if broker actually persisted the message | enable confirm mode and wait for acks before considering a message "sent" |
| hard power failure during fsync window | small window (~200ms) where accepted messages are not yet on disk | publisher confirms close this gap — confirm is sent only after fsync |
| lazy queue + high-throughput consumers | added latency because every delivery requires a disk read | use lazy mode only for large backlogs or slow consumers; normal mode is better for low-latency scenarios |
| memory alarm triggered | broker blocks all publishers (flow control) to prevent OOM | use lazy queues for large backlogs; set memory high watermark appropriately |

> **Tip:** in RabbitMQ 3.12+, the classic queue v2 storage engine improves on lazy queues by moving messages to disk more aggressively by default. For new deployments, consider quorum queues (exercise 17) which provide stronger durability guarantees with Raft-based replication.

## stretch goal

Build a **durability audit** tool:

1. Create 4 queue/message combinations:
   - durable queue + persistent messages
   - durable queue + transient messages
   - non-durable queue + persistent messages
   - non-durable queue + transient messages
2. Publish 10 messages to each.
3. Record the message counts.
4. Restart the broker (`docker compose restart rabbitmq`).
5. Reconnect and record the message counts again.
6. Print a report showing which combinations survived and how many messages were retained.
7. Add publisher confirms to the durable + persistent combination and verify that every confirmed message survives the restart.
