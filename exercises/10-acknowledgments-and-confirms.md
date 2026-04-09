# 10 — acknowledgments and confirms

[Previous: 09-message-properties](09-message-properties.md) | [Next: 11-dead-letter-exchanges](11-dead-letter-exchanges.md)

## objective

Master **consumer acknowledgments** (`ack`, `nack`, `reject`) and **publisher confirms** to build reliable message processing pipelines where no message is silently lost by either side of the broker.

## technical explanation

By default, RabbitMQ has no way to know whether a consumer successfully processed a message or whether a producer's message actually reached the broker. Acknowledgments and confirms fill these two gaps.

### consumer acknowledgments

When a consumer receives a message, it must tell the broker what happened:

- **`basic_ack`** — "I processed this message successfully. Remove it from the queue."
- **`basic_nack`** — "I failed to process this message." Can requeue the message or discard it. Supports multiple messages at once via the `multiple` flag.
- **`basic_reject`** — same as `nack` but for a single message only (no `multiple` flag).

The consumer must choose between two modes:

- **Manual acknowledgment** (`no_ack=false` / `auto_ack=false`) — the consumer explicitly acks or nacks each message. This is the **safe default** for production.
- **Auto-acknowledgment** (`no_ack=true` / `auto_ack=true`) — the broker considers the message acknowledged as soon as it is delivered to the consumer. If the consumer crashes before processing, the message is lost.

### requeue behavior

When you `nack` or `reject` with `requeue=true`, the message goes back to the queue and will be delivered to a consumer again (possibly the same one). With `requeue=false`, the message is either dead-lettered (if a DLX is configured) or discarded.

### the redelivered flag

When a message is redelivered (after a nack/reject with requeue, or after a consumer crash), the `basic.deliver` frame includes `redelivered=true`. Your consumer **must** check this flag to avoid infinite reprocessing loops.

### publisher confirms

Publisher confirms are the only mechanism to guarantee that the broker received and persisted a message. Without confirms, `basic_publish` is fire-and-forget.

1. The producer enables confirm mode on the channel with `confirm_select`.
2. The broker assigns each published message an incrementing sequence number.
3. The broker sends `basic.ack` back to the producer when the message has been accepted (written to disk for persistent messages, or accepted into memory for transient ones).
4. If the broker cannot handle the message, it sends `basic.nack`.

### confirm strategies

| strategy | throughput | simplicity | latency |
|----------|-----------|-----------|---------|
| **Individual confirms** — wait after each publish | lowest | highest | highest |
| **Batch confirms** — publish N messages, then wait for all confirms | medium | medium | medium |
| **Async confirms** — register a callback, keep publishing | highest | lowest | lowest |

## getting started

### 1. inspect unacknowledged messages

```bash
# see messages in various states
docker compose exec rabbitmq rabbitmqctl list_queues name messages messages_ready messages_unacknowledged

# via management API
curl -s -u guest:guest http://localhost:15672/api/queues/%2f/ack_demo | python3 -m json.tool
```

### 2. check consumer status

```bash
# list consumers with their ack mode and prefetch
docker compose exec rabbitmq rabbitmqctl list_consumers queue_name channel_pid consumer_tag ack_required prefetch_count
```

### 3. management UI

Open http://localhost:15672, go to **Queues > ack_demo**. Watch the **Ready** and **Unacknowledged** counters change as you consume and ack messages.

## live coding

### elixir (amqp library)

```bash
cd elixir/rabbitmq-katas
iex -S mix
```

#### consumer with manual ack

```elixir
defmodule AckConsumer do
  def start do
    {:ok, conn} = AMQP.Connection.open("amqp://guest:guest@localhost:5672")
    {:ok, chan} = AMQP.Channel.open(conn)

    AMQP.Queue.declare(chan, "ack_demo", durable: true)
    AMQP.Basic.qos(chan, prefetch_count: 5)

    # no_ack: false is the default, shown explicitly for clarity
    AMQP.Basic.consume(chan, "ack_demo", nil, no_ack: false)

    IO.puts("consuming with manual ack...")

    loop(chan)
  end

  defp loop(chan) do
    receive do
      {:basic_deliver, payload, %{delivery_tag: tag, redelivered: redelivered}} ->
        if redelivered do
          IO.puts("[redelivered] #{payload}")
        end

        case process_message(payload) do
          :ok ->
            AMQP.Basic.ack(chan, tag)
            IO.puts("acked: #{payload}")

          :transient_error ->
            # requeue — will be delivered again
            AMQP.Basic.nack(chan, tag, requeue: true)
            IO.puts("nacked (requeued): #{payload}")

          :permanent_error ->
            # do not requeue — will go to DLX if configured, otherwise discarded
            AMQP.Basic.reject(chan, tag, requeue: false)
            IO.puts("rejected (discarded): #{payload}")
        end

        loop(chan)

      {:basic_consume_ok, _} ->
        loop(chan)
    end
  end

  # stub for demonstration
  defp process_message(payload) do
    cond do
      String.contains?(payload, "fail-transient") -> :transient_error
      String.contains?(payload, "fail-permanent") -> :permanent_error
      true -> :ok
    end
  end
end

AckConsumer.start()
```

#### publisher with confirms

```elixir
{:ok, conn} = AMQP.Connection.open("amqp://guest:guest@localhost:5672")
{:ok, chan} = AMQP.Channel.open(conn)

AMQP.Queue.declare(chan, "ack_demo", durable: true)

# enable publisher confirms
AMQP.Confirm.select(chan)

# publish and wait for individual confirm
AMQP.Basic.publish(chan, "", "ack_demo", "message 1", persistent: true)

case AMQP.Confirm.wait_for_confirms(chan, 5_000) do
  true -> IO.puts("broker confirmed: message 1")
  false -> IO.puts("broker nacked: message 1")
  :timeout -> IO.puts("confirm timed out: message 1")
end

# batch confirms: publish several, then wait once
for i <- 2..10 do
  AMQP.Basic.publish(chan, "", "ack_demo", "message #{i}", persistent: true)
end

case AMQP.Confirm.wait_for_confirms(chan, 5_000) do
  true -> IO.puts("broker confirmed: messages 2-10")
  false -> IO.puts("broker nacked some messages in batch 2-10")
  :timeout -> IO.puts("confirm timed out for batch")
end

AMQP.Connection.close(conn)
```

### node.js (amqplib)

```bash
cd nodejs/rabbitmq-katas
npx tsx src/ack-demo.ts
```

#### consumer with manual ack

```typescript
import amqplib from "amqplib";

const conn = await amqplib.connect("amqp://guest:guest@localhost:5672");
const ch = await conn.createChannel();

await ch.assertQueue("ack_demo", { durable: true });
await ch.prefetch(5);

console.log("consuming with manual ack...");

ch.consume("ack_demo", (msg) => {
  if (!msg) return;

  const body = msg.content.toString();
  const redelivered = msg.fields.redelivered;

  if (redelivered) {
    console.log(`[redelivered] ${body}`);
  }

  if (body.includes("fail-transient")) {
    // nack with requeue
    ch.nack(msg, false, true);
    console.log(`nacked (requeued): ${body}`);
  } else if (body.includes("fail-permanent")) {
    // reject without requeue
    ch.reject(msg, false);
    console.log(`rejected (discarded): ${body}`);
  } else {
    // success
    ch.ack(msg);
    console.log(`acked: ${body}`);
  }
}, { noAck: false });  // manual ack
```

#### publisher with confirms

```typescript
import amqplib from "amqplib";

const conn = await amqplib.connect("amqp://guest:guest@localhost:5672");

// createConfirmChannel enables publisher confirms automatically
const ch = await conn.createConfirmChannel();

await ch.assertQueue("ack_demo", { durable: true });

// individual confirm using the callback
ch.sendToQueue("ack_demo", Buffer.from("message 1"), { persistent: true }, (err) => {
  if (err) {
    console.error("broker nacked: message 1", err);
  } else {
    console.log("broker confirmed: message 1");
  }
});

// batch confirms: publish several, then waitForConfirms
for (let i = 2; i <= 10; i++) {
  ch.sendToQueue("ack_demo", Buffer.from(`message ${i}`), { persistent: true });
}

try {
  await ch.waitForConfirms();
  console.log("broker confirmed: messages 2-10");
} catch (err) {
  console.error("broker nacked some messages in batch 2-10", err);
}

await conn.close();
```

### python (pika)

```bash
cd python/rabbitmq-katas
source .venv/bin/activate
python3
```

#### consumer with manual ack

```python
import pika

connection = pika.BlockingConnection(pika.ConnectionParameters("localhost"))
channel = connection.channel()

channel.queue_declare(queue="ack_demo", durable=True)
channel.basic_qos(prefetch_count=5)

def callback(ch, method, properties, body):
    payload = body.decode()
    redelivered = method.redelivered

    if redelivered:
        print(f"[redelivered] {payload}")

    if "fail-transient" in payload:
        # nack with requeue
        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
        print(f"nacked (requeued): {payload}")
    elif "fail-permanent" in payload:
        # reject without requeue
        ch.basic_reject(delivery_tag=method.delivery_tag, requeue=False)
        print(f"rejected (discarded): {payload}")
    else:
        # success
        ch.basic_ack(delivery_tag=method.delivery_tag)
        print(f"acked: {payload}")

channel.basic_consume(queue="ack_demo", on_message_callback=callback, auto_ack=False)

print("consuming with manual ack...")
channel.start_consuming()
```

#### publisher with confirms

```python
import pika

connection = pika.BlockingConnection(pika.ConnectionParameters("localhost"))
channel = connection.channel()

channel.queue_declare(queue="ack_demo", durable=True)

# enable publisher confirms
channel.confirm_delivery()

# individual confirm — basic_publish returns True/False in confirm mode
# or raises an exception on nack
try:
    channel.basic_publish(
        exchange="",
        routing_key="ack_demo",
        body="message 1",
        properties=pika.BasicProperties(delivery_mode=2),
    )
    print("broker confirmed: message 1")
except pika.exceptions.UnroutableError:
    print("broker nacked: message 1")

# batch: pika's blocking adapter confirms each publish individually,
# so we wrap in a loop and track failures
failed = []
for i in range(2, 11):
    try:
        channel.basic_publish(
            exchange="",
            routing_key="ack_demo",
            body=f"message {i}",
            properties=pika.BasicProperties(delivery_mode=2),
        )
    except pika.exceptions.UnroutableError:
        failed.append(i)

if not failed:
    print("broker confirmed: messages 2-10")
else:
    print(f"broker nacked messages: {failed}")

connection.close()
```

## validation

### consumer acks

1. Publish three messages: `"good message"`, `"fail-transient"`, `"fail-permanent"`.
2. Start the consumer with manual ack.
3. Verify:
   - `"good message"` is acked and removed from the queue.
   - `"fail-transient"` is nacked with requeue and redelivered (watch the `[redelivered]` log).
   - `"fail-permanent"` is rejected and discarded (or dead-lettered if DLX is configured).

```bash
# watch queue state change in real time
watch -n 1 'docker compose exec rabbitmq rabbitmqctl list_queues name messages_ready messages_unacknowledged 2>/dev/null'
```

### publisher confirms

1. Run the publisher with confirms enabled.
2. Verify each publish is confirmed (no nacks, no timeouts).
3. Intentionally publish to a nonexistent exchange to observe a nack/error.

```bash
# verify confirm mode is active on the channel
docker compose exec rabbitmq rabbitmqctl list_channels pid confirm

# check message count
docker compose exec rabbitmq rabbitmqctl list_queues name messages
```

### auto-ack vs manual ack comparison

1. Start a consumer with `auto_ack=true`. Publish 10 messages.
2. Kill the consumer (Ctrl+C) after it prints 5 messages but before it finishes processing all 10.
3. Check the queue: all 10 messages are gone (auto-ack removed them on delivery).
4. Repeat with `auto_ack=false`. Kill after 5 messages.
5. Check the queue: the 5 unacknowledged messages are back in the queue (ready state).

## failure modes and tradeoffs

| scenario | what happens | mitigation |
|----------|-------------|------------|
| Consumer crashes with unacked messages | Broker redelivers all unacked messages to the next available consumer (or the same consumer when it reconnects). | This is the designed behavior. Use manual ack and ensure your processing is **idempotent** — messages may be delivered more than once. |
| `nack` with `requeue=true` in a loop | If the consumer keeps failing and requeuing, the same message bounces forever, creating a "poison message" loop that blocks the queue. | Set a maximum retry count (track in headers). After N retries, reject with `requeue=false` to send to DLX (exercise 11). |
| Auto-ack with slow processing | Messages are acknowledged immediately on delivery. If the consumer is slow and its buffer fills, messages may be lost on crash. | Never use auto-ack in production for messages you cannot afford to lose. |
| Publisher confirms disabled | `basic_publish` is fire-and-forget. Network failures, broker issues, or unroutable messages silently discard messages. | Always enable publisher confirms in production. The throughput cost is small compared to the reliability gain. |
| Batch confirms with one failure | The entire batch is nacked. You do not know which individual message failed. | For critical messages, use individual confirms. For high-throughput scenarios where occasional retries are acceptable, use batch confirms and republish the entire batch on failure. |
| Forgetting to set prefetch | Without prefetch, the broker sends all ready messages to the consumer at once. If the consumer is slow, it buffers thousands of messages in memory. On crash, all are redelivered. | Always set `prefetch_count` with manual ack. Start with a small value (1-10) and tune based on throughput needs. |

> **Caution:** Unacknowledged messages are redelivered on consumer crash — your consumer **must** handle redelivery. Check the `redelivered` flag on `basic.deliver`. If you see a message for the second time, either process it idempotently or route it to a dead letter queue after a retry limit.

> **Tip:** For publisher confirms, **batch confirms** give you good throughput with reasonable reliability. Publish a batch of messages, then call `wait_for_confirms`. If you need per-message guarantees, use individual confirms. If you need maximum throughput, use async confirms with callbacks.

> **Note:** Publisher confirms are the **only** way to know the broker received your message. Neither `basic_publish` returning without error nor a TCP write succeeding guarantees the broker processed the message. The message could be lost in a TCP buffer, during a broker failover, or due to an internal broker error. Only a confirm from the broker is proof of receipt.

## notes

- **`basic_nack` vs `basic_reject`** — `nack` supports a `multiple` flag that acknowledges all messages up to and including the given delivery tag. `reject` only works on a single message. In practice, `nack` is more versatile and is the preferred choice.
- **Prefetch and ack interact** — the broker will not send more messages than the prefetch count until the consumer acks some. This creates natural backpressure. If your prefetch is 10 and you have 10 unacked messages, the broker stops sending until you ack.
- **Delivery tags are channel-scoped** — they are sequential integers starting from 1, unique within a channel. Do not confuse them with message IDs.

## stretch goal

Build a **reliable message processor** that combines publisher confirms and consumer acknowledgments:

1. **Producer**: publish 100 messages with publisher confirms enabled. Track which messages are confirmed. If any are nacked, republish them (up to 3 retries).
2. **Consumer**: process each message with manual ack. Simulate a 10% failure rate (random). On failure, increment a `retry_count` header and nack with `requeue=false` (to send to DLX). Set up a DLX that feeds a retry queue with a TTL. After the TTL expires, messages flow back to the main queue via another binding.
3. **Poison message handling**: if `retry_count` exceeds 3, route to a `dead_letters` queue for manual inspection instead of retrying.
4. Verify end-to-end: all 100 messages are eventually either successfully processed or parked in `dead_letters`. None are lost.
