# 20 — management and observability

[Previous: 19 — clustering and federation](19-clustering-and-federation.md) | [Next: 21 — real-world patterns](21-real-world-patterns.md)

## objective

Use the RabbitMQ management HTTP API, Prometheus metrics endpoint, rabbitmqctl commands, and the firehose tracer to monitor, diagnose, and observe a running RabbitMQ broker. Understand key metrics, alarms, and flow control.

## technical explanation

### management HTTP API

The management plugin exposes a comprehensive REST API on port 15672 (default). Every operation available in the management UI is also available via the API. Key endpoints:

| endpoint | method | description |
|----------|--------|-------------|
| `/api/overview` | GET | cluster name, RabbitMQ version, Erlang version, message rates, queue totals, node info |
| `/api/nodes` | GET | per-node details: memory, disk, file descriptors, processes, uptime |
| `/api/nodes/{name}` | GET | single node detail |
| `/api/queues` | GET | all queues with message counts, rates, consumer counts |
| `/api/queues/{vhost}/{name}` | GET | single queue detail including backing_queue_status |
| `/api/connections` | GET | all client connections with state, channels, protocol, peer address |
| `/api/channels` | GET | all channels with consumer count, prefetch, unacked messages |
| `/api/exchanges` | GET | all exchanges |
| `/api/bindings` | GET | all bindings |
| `/api/consumers` | GET | all consumers with queue, channel, ack mode, prefetch |
| `/api/healthchecks/node` | GET | returns 200 if the node is healthy (useful for load balancer health checks) |
| `/api/healthchecks/node/{node}` | GET | health check for a specific node |
| `/api/alarms` | GET | active alarms (memory, disk) |

All endpoints support JSON. Authentication is via HTTP Basic Auth.

### prometheus metrics

RabbitMQ 3.8+ exposes Prometheus-compatible metrics at:

- `/metrics` — aggregated metrics for the node
- `/metrics/per-object` — per-queue, per-exchange, per-connection metrics (more detailed but more expensive to scrape)
- `/metrics/detailed` — similar to per-object with additional breakdowns

These endpoints are served by the `rabbitmq_prometheus` plugin on the same management port (15672).

Key metric families:

| metric | what it tells you |
|--------|------------------|
| `rabbitmq_queue_messages` | total messages in a queue (ready + unacked) |
| `rabbitmq_queue_messages_ready` | messages waiting to be delivered |
| `rabbitmq_queue_messages_unacked` | messages delivered but not yet acknowledged |
| `rabbitmq_queue_consumers` | number of consumers on a queue |
| `rabbitmq_connections` | total open connections |
| `rabbitmq_channels` | total open channels |
| `rabbitmq_process_resident_memory_bytes` | Erlang VM memory usage |
| `rabbitmq_disk_space_available_bytes` | free disk space |
| `rabbitmq_queue_messages_published_total` | cumulative published message count |
| `rabbitmq_queue_messages_delivered_total` | cumulative delivered message count |

### flow control

When a publisher is sending messages faster than the broker can write them to disk or replicate them, RabbitMQ applies **flow control**. The connection enters a `flow` state, which means the broker is throttling the publisher by delaying protocol-level acknowledgements (channel flow credits).

You can observe flow control in:
- The management UI: connections tab shows "flow" in the state column
- The API: `GET /api/connections` — look for `state: "flow"`
- rabbitmqctl: `rabbitmqctl list_connections name state`

Flow control is a healthy back-pressure mechanism. It prevents the broker from running out of memory. However, sustained flow control indicates the broker is overloaded.

### alarms

RabbitMQ has two built-in alarms:

#### memory alarm

Triggered when the Erlang VM uses more memory than `vm_memory_high_watermark` (default: 40% of system RAM). When the alarm fires:
- All publishers are blocked (connections enter `blocking` or `blocked` state)
- Consumers continue to work (draining the queues reduces memory pressure)
- The broker starts paging messages from memory to disk

#### disk alarm

Triggered when free disk space drops below `disk_free_limit` (default: 50 MB). When the alarm fires:
- All publishers are blocked
- Consumers continue
- This is a critical alarm — at 50 MB, the broker may not have enough space to function

### rabbitmqctl diagnostic commands

| command | purpose |
|---------|---------|
| `rabbitmqctl status` | node health, memory breakdown, file descriptors, disk space, alarms |
| `rabbitmqctl environment` | effective configuration (all settings) |
| `rabbitmqctl report` | comprehensive diagnostic dump (connections, queues, exchanges, bindings, memory, etc.) |
| `rabbitmqctl list_queues` | queue names, message counts, consumer counts, memory, state |
| `rabbitmqctl list_connections` | connection details: peer, state, channels, protocol |
| `rabbitmqctl list_channels` | channel details: connection, consumer count, prefetch, unacked |
| `rabbitmqctl list_consumers` | consumer details: queue, channel tag, ack mode |
| `rabbitmqctl list_exchanges` | exchange names, types, durability |
| `rabbitmqctl list_bindings` | binding details: source, destination, routing key |
| `rabbitmqctl node_health_check` | (deprecated in 3.8+, use `rabbitmq-diagnostics check_running`) |

### firehose tracer

The firehose tracer captures every message that flows through the broker and publishes a copy to the `amq.rabbitmq.trace` exchange. This is invaluable for debugging message flow.

When enabled:
- Every `basic.publish` generates a trace message routed to `publish.<exchange_name>`
- Every `basic.deliver` generates a trace message routed to `deliver.<queue_name>`
- The trace message body is the original message; the headers contain metadata (exchange, routing key, node, connection, channel, etc.)

> **Caution**: The firehose generates a trace message for every publish and every deliver. On a busy broker, this doubles the message throughput and can overwhelm the system. Never enable firehose tracing in production. Use it only in development or staging for short debugging sessions.

> **Tip**: Set `vm_memory_high_watermark` to 0.4 (the default, 40% of system RAM) and `disk_free_limit` to at least 1 GB in production. The default disk limit of 50 MB is dangerously low — by the time the alarm fires, the broker may already be in trouble.

> **Note**: The `/api/healthchecks/node` endpoint returns HTTP 200 when the node is healthy and HTTP 503 when it is not. This is the recommended endpoint for load balancer health checks. It verifies that the node is running, the management plugin is responding, and no alarms are active.

## getting started

### 1. start the broker

```bash
docker compose up -d
docker compose exec rabbitmq rabbitmqctl await_startup
```

### 2. explore rabbitmqctl diagnostics

```bash
# comprehensive node status
docker compose exec rabbitmq rabbitmqctl status

# key sections to look at:
# - Memory: total, connection_readers, queue_procs, mnesia, msg_index, binary
# - Disk: free_disk_limit, free_disk_space
# - File Descriptors: total_used, sockets_used
# - Alarms: (should be empty)

# list all configuration
docker compose exec rabbitmq rabbitmqctl environment

# generate a full diagnostic report
docker compose exec rabbitmq rabbitmqctl report > /tmp/rabbitmq-report.txt
# this file is useful for sending to support teams

# list queues with extended info
docker compose exec rabbitmq rabbitmqctl list_queues \
  name type state messages messages_ready messages_unacknowledged consumers memory

# list connections
docker compose exec rabbitmq rabbitmqctl list_connections \
  name peer_host peer_port state channels protocol heartbeat

# list channels
docker compose exec rabbitmq rabbitmqctl list_channels \
  connection name number consumer_count messages_unacknowledged prefetch_count
```

### 3. explore the management API

```bash
# cluster overview
curl -s -u guest:guest http://localhost:15672/api/overview | python3 -m json.tool

# node details (look at memory, disk, fd usage)
curl -s -u guest:guest http://localhost:15672/api/nodes | python3 -m json.tool

# all queues
curl -s -u guest:guest http://localhost:15672/api/queues | python3 -m json.tool

# all connections
curl -s -u guest:guest http://localhost:15672/api/connections | python3 -m json.tool

# health check (use this for load balancer probes)
curl -s -o /dev/null -w "%{http_code}" -u guest:guest \
  http://localhost:15672/api/healthchecks/node
# should return 200

# check for active alarms
curl -s -u guest:guest http://localhost:15672/api/nodes | \
  python3 -c "import sys,json; nodes=json.load(sys.stdin); [print(f\"{n['name']}: alarms={n.get('alarms', [])}\") for n in nodes]"
```

### 4. explore prometheus metrics

```bash
# aggregated metrics
curl -s -u guest:guest http://localhost:15672/metrics | head -50

# per-object metrics (per-queue, per-connection — more detailed)
curl -s -u guest:guest http://localhost:15672/metrics/per-object | head -100

# filter for specific metrics
curl -s -u guest:guest http://localhost:15672/metrics | grep rabbitmq_queue_messages
curl -s -u guest:guest http://localhost:15672/metrics | grep rabbitmq_connections
curl -s -u guest:guest http://localhost:15672/metrics | grep rabbitmq_process_resident_memory_bytes
```

### 5. enable and use the firehose tracer

```bash
# enable tracing
docker compose exec rabbitmq rabbitmqctl trace_on

# verify the trace exchange exists
curl -s -u guest:guest http://localhost:15672/api/exchanges/%2f/amq.rabbitmq.trace | python3 -m json.tool

# create a queue to capture trace messages
curl -s -u guest:guest -X PUT \
  -H "content-type: application/json" \
  -d '{"durable":false,"auto_delete":true}' \
  http://localhost:15672/api/queues/%2f/trace-sink

# bind it to the trace exchange to capture all publishes
curl -s -u guest:guest -X POST \
  -H "content-type: application/json" \
  -d '{"routing_key":"publish.#"}' \
  http://localhost:15672/api/bindings/%2f/e/amq.rabbitmq.trace/q/trace-sink

# publish a test message to any queue
curl -s -u guest:guest -X POST \
  -H "content-type: application/json" \
  -d '{"properties":{},"routing_key":"hello","payload":"trace me","payload_encoding":"string"}' \
  http://localhost:15672/api/exchanges/%2f/amq.default/publish

# get the trace message
curl -s -u guest:guest -X POST \
  -H "content-type: application/json" \
  -d '{"count":5,"ackmode":"ack_requeue_false","encoding":"auto"}' \
  http://localhost:15672/api/queues/%2f/trace-sink/get | python3 -m json.tool

# IMPORTANT: disable tracing when done
docker compose exec rabbitmq rabbitmqctl trace_off
```

## live coding

### elixir (amqp library)

```bash
cd elixir/rabbitmq-katas
iex -S mix
```

#### monitor connections and queues via the management API

```elixir
# use :httpc (built into Erlang/OTP) to query the management API

# helper function to call the API
api_get = fn path ->
  url = ~c"http://guest:guest@localhost:15672/api/#{path}"
  {:ok, {_, _, body}} = :httpc.request(:get, {url, []}, [], [])
  Jason.decode!(body)
end

# get overview
overview = api_get.("overview")
IO.puts("RabbitMQ #{overview["rabbitmq_version"]} on Erlang #{overview["erlang_version"]}")
IO.puts("Connections: #{overview["object_totals"]["connections"]}")
IO.puts("Channels: #{overview["object_totals"]["channels"]}")
IO.puts("Queues: #{overview["object_totals"]["queues"]}")

# get queue stats
queues = api_get.("queues")
for q <- queues do
  IO.puts("Queue #{q["name"]}: #{q["messages"]} messages, #{q["consumers"]} consumers, type=#{q["type"]}")
end

# check node health
nodes = api_get.("nodes")
for n <- nodes do
  mem_mb = div(n["mem_used"], 1_048_576)
  disk_mb = div(n["disk_free"] || 0, 1_048_576)
  IO.puts("Node #{n["name"]}: mem=#{mem_mb}MB, disk_free=#{disk_mb}MB, alarms=#{inspect(n["alarms"])}")
end
```

#### consume firehose trace messages

```elixir
{:ok, conn} = AMQP.Connection.open("amqp://guest:guest@localhost:5672")
{:ok, chan} = AMQP.Channel.open(conn)

# declare a temporary queue and bind to the trace exchange
{:ok, %{queue: trace_queue}} = AMQP.Queue.declare(chan, "", exclusive: true, auto_delete: true)
:ok = AMQP.Queue.bind(chan, trace_queue, "amq.rabbitmq.trace", routing_key: "#")

{:ok, _} = AMQP.Basic.consume(chan, trace_queue, nil, no_ack: true)

IO.puts("Listening for trace messages (enable tracing with: rabbitmqctl trace_on)")
IO.puts("Publish a message to any queue to see the trace...")

# loop to receive trace messages
Stream.repeatedly(fn ->
  receive do
    {:basic_deliver, payload, %{routing_key: routing_key, headers: headers}} ->
      IO.puts("\n--- TRACE ---")
      IO.puts("Routing key: #{routing_key}")

      if headers do
        for {key, _type, value} <- headers do
          IO.puts("  #{key}: #{inspect(value)}")
        end
      end

      IO.puts("Payload: #{String.slice(payload, 0, 200)}")
  after
    30_000 -> IO.puts("No trace messages in 30s")
  end
end)
|> Stream.take(10)
|> Stream.run()

AMQP.Channel.close(chan)
AMQP.Connection.close(conn)
```

#### trigger and observe flow control

```elixir
{:ok, conn} = AMQP.Connection.open("amqp://guest:guest@localhost:5672")
{:ok, chan} = AMQP.Channel.open(conn)
{:ok, _} = AMQP.Queue.declare(chan, "flow-test", durable: true)

# publish messages as fast as possible to trigger flow control
IO.puts("Publishing rapidly to trigger flow control...")
IO.puts("Watch the connection state in the management UI or run:")
IO.puts("  rabbitmqctl list_connections name state")

for i <- 1..100_000 do
  AMQP.Basic.publish(chan, "", "flow-test", String.duplicate("x", 10_000), persistent: true)
  if rem(i, 10_000) == 0, do: IO.puts("Published #{i} messages")
end

AMQP.Channel.close(chan)
AMQP.Connection.close(conn)
```

### node.js (amqplib)

```bash
cd nodejs/rabbitmq-katas
npx tsx
```

#### query the management API

```javascript
import http from "http";

function apiGet(path) {
  return new Promise((resolve, reject) => {
    const options = {
      hostname: "localhost",
      port: 15672,
      path: `/api/${path}`,
      method: "GET",
      headers: {
        Authorization: "Basic " + Buffer.from("guest:guest").toString("base64"),
      },
    };
    const req = http.request(options, (res) => {
      let data = "";
      res.on("data", (chunk) => (data += chunk));
      res.on("end", () => resolve(JSON.parse(data)));
    });
    req.on("error", reject);
    req.end();
  });
}

async function monitor() {
  // overview
  const overview = await apiGet("overview");
  console.log(`RabbitMQ ${overview.rabbitmq_version} on Erlang ${overview.erlang_version}`);
  console.log(`Connections: ${overview.object_totals.connections}`);
  console.log(`Channels: ${overview.object_totals.channels}`);
  console.log(`Queues: ${overview.object_totals.queues}`);
  console.log();

  // queues
  const queues = await apiGet("queues");
  for (const q of queues) {
    console.log(`Queue ${q.name}: ${q.messages} messages, ${q.consumers} consumers, type=${q.type}`);
  }
  console.log();

  // nodes
  const nodes = await apiGet("nodes");
  for (const n of nodes) {
    const memMB = Math.round(n.mem_used / 1048576);
    const diskMB = Math.round((n.disk_free || 0) / 1048576);
    console.log(`Node ${n.name}: mem=${memMB}MB, disk_free=${diskMB}MB, alarms=${JSON.stringify(n.alarms)}`);
  }
  console.log();

  // connections with state
  const connections = await apiGet("connections");
  for (const c of connections) {
    console.log(`Connection ${c.name}: state=${c.state}, channels=${c.channels}, protocol=${c.protocol}`);
  }
  console.log();

  // health check
  try {
    const health = await apiGet("healthchecks/node");
    console.log(`Health check: ${health.status}`);
  } catch (e) {
    console.log(`Health check failed: ${e.message}`);
  }
}

monitor();
```

#### consume firehose trace messages

```javascript
import amqplib from "amqplib";

async function traceConsumer() {
  const conn = await amqplib.connect("amqp://guest:guest@localhost:5672");
  const ch = await conn.createChannel();

  // declare an exclusive, auto-delete queue
  const { queue } = await ch.assertQueue("", { exclusive: true, autoDelete: true });

  // bind to the trace exchange for all events
  await ch.bindQueue(queue, "amq.rabbitmq.trace", "#");

  console.log("Listening for trace messages...");
  console.log("Enable tracing with: docker compose exec rabbitmq rabbitmqctl trace_on");
  console.log("Then publish a message to any queue to see the trace.\n");

  ch.consume(queue, (msg) => {
    if (!msg) return;
    console.log("--- TRACE ---");
    console.log(`Routing key: ${msg.fields.routingKey}`);
    const headers = msg.properties.headers || {};
    for (const [key, value] of Object.entries(headers)) {
      console.log(`  ${key}: ${JSON.stringify(value)}`);
    }
    console.log(`Payload: ${msg.content.toString().substring(0, 200)}`);
    console.log();
    ch.ack(msg);
  });
}

traceConsumer();
```

#### trigger flow control and monitor connection state

```javascript
import amqplib from "amqplib";
import http from "http";

async function flowControlDemo() {
  const conn = await amqplib.connect("amqp://guest:guest@localhost:5672");
  const ch = await conn.createChannel();

  await ch.assertQueue("flow-test", { durable: true });

  console.log("Publishing rapidly to trigger flow control...");
  console.log("In another terminal, run:");
  console.log("  docker compose exec rabbitmq rabbitmqctl list_connections name state\n");

  const bigPayload = Buffer.alloc(10000, "x");

  for (let i = 1; i <= 100000; i++) {
    const ok = ch.sendToQueue("flow-test", bigPayload, { persistent: true });
    if (!ok) {
      // channel buffer is full — wait for drain
      console.log(`Backpressure at message ${i} — waiting for drain`);
      await new Promise((resolve) => ch.once("drain", resolve));
    }
    if (i % 10000 === 0) console.log(`Published ${i} messages`);
  }

  // check connection state via API
  http.get(
    "http://localhost:15672/api/connections",
    { headers: { Authorization: "Basic " + Buffer.from("guest:guest").toString("base64") } },
    (res) => {
      let data = "";
      res.on("data", (chunk) => (data += chunk));
      res.on("end", () => {
        const conns = JSON.parse(data);
        for (const c of conns) {
          console.log(`Connection ${c.name}: state=${c.state}`);
        }
      });
    }
  );

  await ch.close();
  await conn.close();
}

flowControlDemo();
```

### python (pika)

```bash
cd python/rabbitmq-katas
source .venv/bin/activate
python3
```

#### query the management API

```python
# pip install requests
import requests
import json

# overview
overview = requests.get("http://localhost:15672/api/overview", auth=("guest", "guest")).json()
print(f"RabbitMQ {overview['rabbitmq_version']} on Erlang {overview['erlang_version']}")
print(f"Connections: {overview['object_totals']['connections']}")
print(f"Channels: {overview['object_totals']['channels']}")
print(f"Queues: {overview['object_totals']['queues']}")
print()

# queues
queues = requests.get("http://localhost:15672/api/queues", auth=("guest", "guest")).json()
for q in queues:
    print(f"Queue {q['name']}: {q['messages']} messages, "
          f"{q['consumers']} consumers, type={q.get('type', 'classic')}")
print()

# nodes (memory, disk, alarms)
nodes = requests.get("http://localhost:15672/api/nodes", auth=("guest", "guest")).json()
for n in nodes:
    mem_mb = n["mem_used"] // 1048576
    disk_mb = (n.get("disk_free", 0) or 0) // 1048576
    print(f"Node {n['name']}: mem={mem_mb}MB, disk_free={disk_mb}MB, "
          f"alarms={n.get('alarms', [])}")
print()

# connections
connections = requests.get("http://localhost:15672/api/connections", auth=("guest", "guest")).json()
for c in connections:
    print(f"Connection {c['name']}: state={c['state']}, channels={c['channels']}")
print()

# health check
health = requests.get("http://localhost:15672/api/healthchecks/node", auth=("guest", "guest"))
print(f"Health check: HTTP {health.status_code} — {health.json().get('status', 'unknown')}")
```

#### fetch and parse prometheus metrics

```python
# pip install requests
import requests

metrics = requests.get("http://localhost:15672/metrics", auth=("guest", "guest")).text

# parse specific metrics
for line in metrics.splitlines():
    if line.startswith("#"):
        continue
    if any(m in line for m in [
        "rabbitmq_connections ",
        "rabbitmq_channels ",
        "rabbitmq_queues ",
        "rabbitmq_process_resident_memory_bytes ",
        "rabbitmq_disk_space_available_bytes ",
    ]):
        print(line)
```

#### consume firehose trace messages

```python
import pika

connection = pika.BlockingConnection(
    pika.ConnectionParameters(host="localhost", port=5672,
                              credentials=pika.PlainCredentials("guest", "guest"))
)
channel = connection.channel()

# declare an exclusive auto-delete queue
result = channel.queue_declare(queue="", exclusive=True, auto_delete=True)
trace_queue = result.method.queue

# bind to the trace exchange
channel.queue_bind(exchange="amq.rabbitmq.trace", queue=trace_queue, routing_key="#")

print("Listening for trace messages...")
print("Enable tracing: docker compose exec rabbitmq rabbitmqctl trace_on")
print("Publish a message to see the trace.\n")

def on_trace(ch, method, properties, body):
    print("--- TRACE ---")
    print(f"Routing key: {method.routing_key}")
    headers = properties.headers or {}
    for key, value in headers.items():
        print(f"  {key}: {value}")
    print(f"Payload: {body[:200].decode(errors='replace')}")
    print()

channel.basic_consume(queue=trace_queue, on_message_callback=on_trace, auto_ack=True)
channel.start_consuming()
```

#### build a simple monitoring dashboard

```python
# pip install requests
import requests
import time
import os

def clear_screen():
    os.system("clear" if os.name == "posix" else "cls")

def dashboard():
    """Simple terminal dashboard that refreshes every 5 seconds."""
    while True:
        try:
            clear_screen()
            print("=== RabbitMQ Monitoring Dashboard ===\n")

            # overview
            ov = requests.get("http://localhost:15672/api/overview",
                              auth=("guest", "guest"), timeout=5).json()
            rates = ov.get("message_stats", {})
            print(f"Version: {ov['rabbitmq_version']}")
            print(f"Uptime:  {ov['node']} — {ov.get('uptime', '?')}ms")
            print(f"Publish rate: {rates.get('publish_details', {}).get('rate', 0):.1f} msg/s")
            print(f"Deliver rate: {rates.get('deliver_get_details', {}).get('rate', 0):.1f} msg/s")
            print()

            # nodes
            nodes = requests.get("http://localhost:15672/api/nodes",
                                 auth=("guest", "guest"), timeout=5).json()
            print("--- Nodes ---")
            for n in nodes:
                mem_pct = n["mem_used"] / n.get("mem_limit", 1) * 100
                alarms = n.get("alarms", [])
                alarm_str = " ALARM!" if alarms else ""
                print(f"  {n['name']}: mem={mem_pct:.1f}% fd={n['fd_used']}/{n['fd_total']}{alarm_str}")
            print()

            # queues
            queues = requests.get("http://localhost:15672/api/queues",
                                  auth=("guest", "guest"), timeout=5).json()
            print("--- Queues ---")
            print(f"  {'name':<30} {'type':<10} {'ready':>8} {'unacked':>8} {'consumers':>10}")
            for q in queues:
                print(f"  {q['name']:<30} {q.get('type','classic'):<10} "
                      f"{q.get('messages_ready',0):>8} "
                      f"{q.get('messages_unacknowledged',0):>8} "
                      f"{q.get('consumers',0):>10}")
            print()

            # connections
            conns = requests.get("http://localhost:15672/api/connections",
                                 auth=("guest", "guest"), timeout=5).json()
            print("--- Connections ---")
            for c in conns:
                state_marker = " [FLOW]" if c["state"] == "flow" else ""
                state_marker = " [BLOCKED]" if c["state"] == "blocked" else state_marker
                print(f"  {c['name']}: state={c['state']}{state_marker} ch={c['channels']}")

            print(f"\nRefreshing in 5s... (Ctrl+C to stop)")
            time.sleep(5)

        except KeyboardInterrupt:
            print("\nDashboard stopped.")
            break
        except Exception as e:
            print(f"Error: {e}")
            time.sleep(5)

dashboard()
```

## validation

### verify management API access

```bash
# basic health check — should return HTTP 200
curl -s -o /dev/null -w "HTTP %{http_code}\n" -u guest:guest \
  http://localhost:15672/api/healthchecks/node

# overview should return valid JSON
curl -s -u guest:guest http://localhost:15672/api/overview | python3 -c "import sys,json; d=json.load(sys.stdin); print(f'OK: RabbitMQ {d[\"rabbitmq_version\"]}')"
```

### verify prometheus metrics endpoint

```bash
# should return text/plain with prometheus-formatted metrics
curl -s -u guest:guest http://localhost:15672/metrics | head -5
# lines should start with "# HELP" or "# TYPE" or a metric name

# verify specific metrics exist
curl -s -u guest:guest http://localhost:15672/metrics | grep -c "^rabbitmq_"
# should return a count > 0
```

### verify firehose tracing

```bash
# enable tracing
docker compose exec rabbitmq rabbitmqctl trace_on

# create a trace sink queue
curl -s -u guest:guest -X PUT \
  -H "content-type: application/json" \
  -d '{"auto_delete":true}' \
  http://localhost:15672/api/queues/%2f/trace-verify

curl -s -u guest:guest -X POST \
  -H "content-type: application/json" \
  -d '{"routing_key":"#"}' \
  http://localhost:15672/api/bindings/%2f/e/amq.rabbitmq.trace/q/trace-verify

# publish a test message
curl -s -u guest:guest -X POST \
  -H "content-type: application/json" \
  -d '{"properties":{},"routing_key":"hello","payload":"test","payload_encoding":"string"}' \
  http://localhost:15672/api/exchanges/%2f/amq.default/publish

# get trace messages — should show the publish event
curl -s -u guest:guest -X POST \
  -H "content-type: application/json" \
  -d '{"count":5,"ackmode":"ack_requeue_false","encoding":"auto"}' \
  http://localhost:15672/api/queues/%2f/trace-verify/get | python3 -m json.tool

# disable tracing
docker compose exec rabbitmq rabbitmqctl trace_off
```

### verify alarm detection

```bash
# check for active alarms (should be empty on a healthy broker)
docker compose exec rabbitmq rabbitmqctl status | grep -A5 "Alarms"

# via API
curl -s -u guest:guest http://localhost:15672/api/nodes | \
  python3 -c "import sys,json; [print(f\"{n['name']}: {n.get('alarms', [])}\") for n in json.load(sys.stdin)]"
```

## failure modes and tradeoffs

| failure | symptom | mitigation |
|---------|---------|------------|
| memory alarm fires | all publishers blocked; management UI shows alarm | add more RAM, drain queues, enable lazy/quorum queues to reduce in-memory footprint |
| disk alarm fires | all publishers blocked; broker at risk | free disk space immediately; increase `disk_free_limit` to get earlier warning |
| flow control on connections | publishers slow down; connection state shows "flow" | scale consumers, reduce publish rate, add more nodes |
| scraping `/metrics/per-object` on a broker with thousands of queues | slow response, high CPU during scrape | use `/metrics` (aggregated) or increase scrape interval; filter with Prometheus relabeling |
| firehose left on in production | message throughput doubles; disk and memory usage spike | always disable tracing after debugging; use a timer or script to auto-disable |
| management API authentication exposed | unauthorized access to broker configuration | use HTTPS with TLS; restrict management port access; use non-default credentials |
| relying solely on `/api/healthchecks/node` | misses application-level issues (e.g., queue buildup) | combine with queue-depth checks and consumer-count checks |

## stretch goal

1. Set up a Prometheus scrape configuration that pulls from `http://localhost:15672/metrics` every 15 seconds. If you have Grafana, import the official [RabbitMQ Grafana dashboard](https://grafana.com/grafana/dashboards/10991-rabbitmq-overview/) and observe the metrics in real time.

2. Write a script that polls `/api/queues` every 10 seconds and alerts (prints a warning) when any queue has more than 1000 messages ready or 0 consumers. This simulates a basic monitoring check.

3. Trigger a memory alarm by setting a very low watermark:
   ```bash
   docker compose exec rabbitmq rabbitmqctl set_vm_memory_high_watermark 0.0001
   ```
   Observe that publishers are blocked. Then reset it:
   ```bash
   docker compose exec rabbitmq rabbitmqctl set_vm_memory_high_watermark 0.4
   ```

4. Enable the firehose, publish 100 messages to a queue, and consume them. Count the trace messages generated — you should see approximately 200 (100 publish traces + 100 deliver traces). This demonstrates why firehose must never run in production.
