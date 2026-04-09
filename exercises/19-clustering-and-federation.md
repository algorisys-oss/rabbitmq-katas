# 19 — clustering and federation

[Previous: 18 — streams](18-streams.md) | [Next: 20 — management and observability](20-management-and-observability.md)

## objective

Run a 3-node RabbitMQ cluster, observe how queues, exchanges, and bindings behave across nodes, and explore the federation and shovel plugins for moving messages between brokers or clusters.

## technical explanation

### clustering

A RabbitMQ cluster is a group of nodes that share metadata and work together as a single logical broker. All nodes in a cluster share:

- Users, vhosts, and permissions
- Exchanges, bindings, and queue metadata (name, type, arguments)
- Runtime parameters and policies

What is **not** shared automatically:

- **Classic queue data** — a classic queue's messages live on the node where the queue was declared (the "owner" node). Other nodes proxy requests to the owner. If the owner goes down, the queue is unavailable.
- **Quorum queue data** — replicated across a configurable number of nodes via Raft. Survives minority node loss.
- **Stream data** — replicated across nodes. Survives minority node loss.

This is why quorum queues (exercise 17) are the recommended default: they combine cluster-wide metadata sharing with data replication.

### node types

- **Disc node** — stores metadata on disk. At least one disc node is required in a cluster.
- **RAM node** — stores metadata only in memory. Faster for transient metadata changes, but loses all metadata on restart. Rarely used in practice.

### client connections in a cluster

A client can connect to any node in the cluster. If the client publishes to or consumes from a queue whose leader is on a different node, the connected node proxies the operation. This adds a network hop and slightly increases latency.

For best performance, connect clients to the node that hosts the queue leader. Load balancers should ideally be queue-aware, but in practice a round-robin load balancer across cluster nodes works fine for most workloads.

### the shovel plugin

A shovel moves messages from a source (queue or exchange on one broker) to a destination (exchange or queue on another broker). It is a point-to-point message mover.

Use cases:
- Migrating messages between brokers during an upgrade
- Bridging messages between two clusters that are not federated
- Moving messages from a local broker to a cloud broker

Shovels can be defined statically (in config files) or dynamically (via the management API).

### the federation plugin

Federation replicates exchanges or queues across clusters without requiring them to be in the same cluster. Unlike clustering, federation works over WAN links (high latency, unreliable).

- **Exchange federation** — an upstream exchange on cluster A is linked to a downstream exchange on cluster B. Messages published to the upstream are forwarded to the downstream. The topology is logical: the downstream exchange subscribes to the upstream.
- **Queue federation** — a downstream queue on cluster B pulls messages from an upstream queue on cluster A. Messages are moved, not copied: once consumed from the downstream, they are gone from the upstream.

Federation uses AMQP connections between brokers, so it tolerates network interruptions and reconnects automatically.

### clustering vs federation vs shovel

| concern | clustering | federation | shovel |
|---------|-----------|-----------|--------|
| network | LAN (low latency, reliable) | WAN-tolerant | WAN-tolerant |
| metadata sharing | full (users, exchanges, queues) | none — brokers are independent | none |
| message flow | transparent proxying | exchange or queue subscription | point-to-point transfer |
| topology | all nodes form one logical broker | independent brokers linked by policy | independent brokers linked by shovel config |
| use case | HA within a data center | geo-distributed, cross-DC replication | migration, bridging |

### network partition handling

When nodes in a cluster lose connectivity, a network partition occurs. RabbitMQ provides three handling modes:

| mode | behavior |
|------|----------|
| `ignore` | do nothing — both sides continue operating independently, risking split-brain (divergent queue state). You must manually resolve. |
| `pause_minority` | nodes on the minority side of the partition stop accepting client connections and pause. When the partition heals, they rejoin. This avoids split-brain but reduces availability. |
| `autoheal` | when the partition heals, the node with fewer client connections restarts. This is automatic but may lose messages on the restarting side. |

> **Caution**: Classic mirrored queues (ha-mode policy) are deprecated as of RabbitMQ 3.13 and will be removed in a future release. Use quorum queues for data replication instead. Classic mirrored queues have known issues with synchronization, split-brain, and performance.

> **Tip**: Use federation for WAN links (lossy, high-latency connections between data centers). Use clustering for LAN (low-latency, reliable networks within a single data center). Trying to cluster over a WAN leads to frequent network partitions and degraded performance.

> **Note**: Network partition handling modes (`ignore`, `pause_minority`, `autoheal`) are configured in `rabbitmq.conf` with the `cluster_partition_handling` setting. The default is `ignore`. For production, `pause_minority` is the safest choice.

## getting started

### 1. start the 3-node cluster

This exercise uses `docker-compose.cluster.yml`, which defines three RabbitMQ nodes:

| node | AMQP port | management port |
|------|-----------|-----------------|
| rabbitmq1 | 5673 | 15673 |
| rabbitmq2 | 5674 | 15674 |
| rabbitmq3 | 5675 | 15675 |

```bash
docker compose -f docker-compose.cluster.yml up -d

# wait for all nodes to start
docker compose -f docker-compose.cluster.yml exec rabbitmq1 rabbitmqctl await_startup
docker compose -f docker-compose.cluster.yml exec rabbitmq2 rabbitmqctl await_startup
docker compose -f docker-compose.cluster.yml exec rabbitmq3 rabbitmqctl await_startup
```

### 2. verify the cluster

```bash
# check cluster status from node 1
docker compose -f docker-compose.cluster.yml exec rabbitmq1 rabbitmqctl cluster_status

# you should see all 3 nodes under "Running Nodes":
# rabbit@rabbitmq1
# rabbit@rabbitmq2
# rabbit@rabbitmq3

# list nodes and their types
docker compose -f docker-compose.cluster.yml exec rabbitmq1 \
  rabbitmqctl cluster_status --formatter json | python3 -m json.tool
```

### 3. explore the cluster from the management UI

Open any of the three management UIs:
- [http://localhost:15673](http://localhost:15673) (node 1)
- [http://localhost:15674](http://localhost:15674) (node 2)
- [http://localhost:15675](http://localhost:15675) (node 3)

All three show the same cluster view. On the **Overview** tab, you should see all 3 nodes listed. The **Nodes** section shows memory, disk, and file descriptor usage per node.

### 4. observe queue placement

```bash
# declare a classic queue on node 1
curl -s -u guest:guest -X PUT \
  -H "content-type: application/json" \
  -d '{"durable":true}' \
  http://localhost:15673/api/queues/%2f/classic-on-node1

# declare a quorum queue (replicated across all nodes)
curl -s -u guest:guest -X PUT \
  -H "content-type: application/json" \
  -d '{"durable":true,"arguments":{"x-queue-type":"quorum"}}' \
  http://localhost:15673/api/queues/%2f/quorum-replicated

# check where queues live
docker compose -f docker-compose.cluster.yml exec rabbitmq1 \
  rabbitmqctl list_queues name type leader members
# classic-on-node1    classic   rabbit@rabbitmq1   (no members — single node)
# quorum-replicated   quorum    rabbit@rabbitmq1   [rabbit@rabbitmq1, rabbit@rabbitmq2, rabbit@rabbitmq3]
```

### 5. test node failure

```bash
# publish messages to both queues
for i in $(seq 1 5); do
  curl -s -u guest:guest -X POST \
    -H "content-type: application/json" \
    -d "{\"properties\":{\"delivery_mode\":2},\"routing_key\":\"classic-on-node1\",\"payload\":\"msg-$i\",\"payload_encoding\":\"string\"}" \
    http://localhost:15673/api/exchanges/%2f/amq.default/publish

  curl -s -u guest:guest -X POST \
    -H "content-type: application/json" \
    -d "{\"properties\":{\"delivery_mode\":2},\"routing_key\":\"quorum-replicated\",\"payload\":\"msg-$i\",\"payload_encoding\":\"string\"}" \
    http://localhost:15673/api/exchanges/%2f/amq.default/publish
done

# stop node 1
docker compose -f docker-compose.cluster.yml stop rabbitmq1

# check from node 2 — quorum queue should be available, classic queue should not
docker compose -f docker-compose.cluster.yml exec rabbitmq2 \
  rabbitmqctl list_queues name type messages state
# quorum-replicated   quorum   5   running    (new leader elected)
# classic-on-node1    classic       down       (owner node is down)

# bring node 1 back
docker compose -f docker-compose.cluster.yml start rabbitmq1
docker compose -f docker-compose.cluster.yml exec rabbitmq1 rabbitmqctl await_startup
```

### 6. enable federation and shovel plugins

```bash
docker compose -f docker-compose.cluster.yml exec rabbitmq1 \
  rabbitmq-plugins enable rabbitmq_federation rabbitmq_federation_management rabbitmq_shovel rabbitmq_shovel_management

docker compose -f docker-compose.cluster.yml exec rabbitmq2 \
  rabbitmq-plugins enable rabbitmq_federation rabbitmq_federation_management rabbitmq_shovel rabbitmq_shovel_management

docker compose -f docker-compose.cluster.yml exec rabbitmq3 \
  rabbitmq-plugins enable rabbitmq_federation rabbitmq_federation_management rabbitmq_shovel rabbitmq_shovel_management
```

## live coding

### elixir (amqp library)

```bash
cd elixir/rabbitmq-katas
iex -S mix
```

#### connect to different nodes and observe behavior

```elixir
# connect to node 1
{:ok, conn1} = AMQP.Connection.open("amqp://guest:guest@localhost:5673")
{:ok, chan1} = AMQP.Channel.open(conn1)

# connect to node 2
{:ok, conn2} = AMQP.Connection.open("amqp://guest:guest@localhost:5674")
{:ok, chan2} = AMQP.Channel.open(conn2)

# declare a quorum queue from node 1
{:ok, _} = AMQP.Queue.declare(chan1, "cluster-test",
  durable: true,
  arguments: [{"x-queue-type", :longstr, "quorum"}]
)

# publish from node 1
for i <- 1..10 do
  :ok = AMQP.Basic.publish(chan1, "", "cluster-test", "from-node1-#{i}", persistent: true)
end
IO.puts("Published 10 messages via node 1")

# consume from node 2 — works because cluster shares metadata
:ok = AMQP.Basic.qos(chan2, prefetch_count: 10)
{:ok, _} = AMQP.Basic.consume(chan2, "cluster-test")

for _ <- 1..10 do
  receive do
    {:basic_deliver, payload, %{delivery_tag: tag}} ->
      IO.puts("Consumed via node 2: #{payload}")
      AMQP.Basic.ack(chan2, tag)
  end
end

AMQP.Channel.close(chan1)
AMQP.Channel.close(chan2)
AMQP.Connection.close(conn1)
AMQP.Connection.close(conn2)
```

#### set up a dynamic shovel via the management API

```elixir
# this uses HTTPoison or :httpc to call the management API
# alternatively, use curl in a shell

# in the REPL, demonstrate the concept:
IO.puts("""
To set up a shovel from queue "source" on node1 to queue "dest" on node2:

curl -s -u guest:guest -X PUT \\
  -H "content-type: application/json" \\
  -d '{
    "value": {
      "src-protocol": "amqp091",
      "src-uri": "amqp://guest:guest@rabbitmq1:5672",
      "src-queue": "source",
      "dest-protocol": "amqp091",
      "dest-uri": "amqp://guest:guest@rabbitmq2:5672",
      "dest-queue": "dest"
    }
  }' \\
  http://localhost:15673/api/parameters/shovel/%2f/my-shovel
""")
```

### node.js (amqplib)

```bash
cd nodejs/rabbitmq-katas
npx tsx
```

#### publish and consume across nodes

```javascript
import amqplib from "amqplib";

async function crossNodeDemo() {
  // connect to two different nodes
  const conn1 = await amqplib.connect("amqp://guest:guest@localhost:5673");
  const conn2 = await amqplib.connect("amqp://guest:guest@localhost:5674");

  const ch1 = await conn1.createChannel();
  const ch2 = await conn2.createChannel();

  // declare a quorum queue from node 1
  await ch1.assertQueue("cluster-test", {
    durable: true,
    arguments: { "x-queue-type": "quorum" },
  });

  // publish 10 messages from node 1
  for (let i = 1; i <= 10; i++) {
    ch1.sendToQueue("cluster-test", Buffer.from(`from-node1-${i}`), {
      persistent: true,
    });
  }
  console.log("Published 10 messages via node 1");

  // consume from node 2
  ch2.prefetch(10);
  let count = 0;
  await new Promise((resolve) => {
    ch2.consume("cluster-test", (msg) => {
      if (!msg) return;
      count++;
      console.log(`Consumed via node 2: ${msg.content.toString()}`);
      ch2.ack(msg);
      if (count >= 10) resolve();
    });
  });

  console.log("All 10 messages consumed from node 2");

  await ch1.close();
  await ch2.close();
  await conn1.close();
  await conn2.close();
}

crossNodeDemo();
```

#### set up a shovel dynamically

```javascript
import http from "http";

function createShovel() {
  const data = JSON.stringify({
    value: {
      "src-protocol": "amqp091",
      "src-uri": "amqp://guest:guest@rabbitmq1:5672",
      "src-queue": "source",
      "dest-protocol": "amqp091",
      "dest-uri": "amqp://guest:guest@rabbitmq2:5672",
      "dest-queue": "dest",
    },
  });

  const options = {
    hostname: "localhost",
    port: 15673,
    path: "/api/parameters/shovel/%2f/my-shovel",
    method: "PUT",
    headers: {
      "Content-Type": "application/json",
      Authorization: "Basic " + Buffer.from("guest:guest").toString("base64"),
    },
  };

  const req = http.request(options, (res) => {
    console.log(`Shovel created: ${res.statusCode}`);
    res.on("data", (d) => process.stdout.write(d));
  });

  req.write(data);
  req.end();
}

createShovel();
```

#### set up exchange federation

```javascript
import http from "http";

// step 1: define an upstream on node 2 pointing to node 1
function setUpstream() {
  const data = JSON.stringify({
    value: {
      uri: "amqp://guest:guest@rabbitmq1:5672",
    },
  });

  const options = {
    hostname: "localhost",
    port: 15674,  // node 2 management
    path: "/api/parameters/federation-upstream/%2f/upstream-node1",
    method: "PUT",
    headers: {
      "Content-Type": "application/json",
      Authorization: "Basic " + Buffer.from("guest:guest").toString("base64"),
    },
  };

  return new Promise((resolve) => {
    const req = http.request(options, (res) => {
      console.log(`Upstream defined: ${res.statusCode}`);
      resolve();
    });
    req.write(data);
    req.end();
  });
}

// step 2: create a policy that federates exchanges matching "federated.*"
function setFederationPolicy() {
  const data = JSON.stringify({
    pattern: "^federated\\.",
    definition: { "federation-upstream": "upstream-node1" },
    "apply-to": "exchanges",
  });

  const options = {
    hostname: "localhost",
    port: 15674,
    path: "/api/policies/%2f/federate-exchanges",
    method: "PUT",
    headers: {
      "Content-Type": "application/json",
      Authorization: "Basic " + Buffer.from("guest:guest").toString("base64"),
    },
  };

  return new Promise((resolve) => {
    const req = http.request(options, (res) => {
      console.log(`Federation policy created: ${res.statusCode}`);
      resolve();
    });
    req.write(data);
    req.end();
  });
}

async function main() {
  await setUpstream();
  await setFederationPolicy();
  console.log("Federation configured: exchanges matching 'federated.*' on node 2 will pull from node 1");
}

main();
```

### python (pika)

```bash
cd python/rabbitmq-katas
source .venv/bin/activate
python3
```

#### publish and consume across nodes

```python
import pika

# connect to node 1
conn1 = pika.BlockingConnection(
    pika.ConnectionParameters(host="localhost", port=5673,
                              credentials=pika.PlainCredentials("guest", "guest"))
)
ch1 = conn1.channel()

# connect to node 2
conn2 = pika.BlockingConnection(
    pika.ConnectionParameters(host="localhost", port=5674,
                              credentials=pika.PlainCredentials("guest", "guest"))
)
ch2 = conn2.channel()

# declare a quorum queue from node 1
ch1.queue_declare(
    queue="cluster-test",
    durable=True,
    arguments={"x-queue-type": "quorum"},
)

# publish 10 messages from node 1
for i in range(1, 11):
    ch1.basic_publish(
        exchange="", routing_key="cluster-test",
        body=f"from-node1-{i}",
        properties=pika.BasicProperties(delivery_mode=2),
    )
print("Published 10 messages via node 1")

# consume from node 2
ch2.basic_qos(prefetch_count=10)
count = 0

def on_message(ch, method, properties, body):
    global count
    count += 1
    print(f"Consumed via node 2: {body.decode()}")
    ch.basic_ack(delivery_tag=method.delivery_tag)
    if count >= 10:
        ch.stop_consuming()

ch2.basic_consume(queue="cluster-test", on_message_callback=on_message)
ch2.start_consuming()

print("All 10 messages consumed from node 2")
conn1.close()
conn2.close()
```

#### set up a shovel via the management API

```python
# pip install requests
import requests

# create source and destination queues
requests.put(
    "http://localhost:15673/api/queues/%2f/source",
    json={"durable": True},
    auth=("guest", "guest"),
)
requests.put(
    "http://localhost:15674/api/queues/%2f/dest",
    json={"durable": True},
    auth=("guest", "guest"),
)

# create a dynamic shovel
response = requests.put(
    "http://localhost:15673/api/parameters/shovel/%2f/my-shovel",
    json={
        "value": {
            "src-protocol": "amqp091",
            "src-uri": "amqp://guest:guest@rabbitmq1:5672",
            "src-queue": "source",
            "dest-protocol": "amqp091",
            "dest-uri": "amqp://guest:guest@rabbitmq2:5672",
            "dest-queue": "dest",
        }
    },
    auth=("guest", "guest"),
)
print(f"Shovel created: {response.status_code}")

# publish a message to the source queue
requests.post(
    "http://localhost:15673/api/exchanges/%2f/amq.default/publish",
    json={
        "properties": {"delivery_mode": 2},
        "routing_key": "source",
        "payload": "shoveled message",
        "payload_encoding": "string",
    },
    auth=("guest", "guest"),
)

# check the shovel status
import time
time.sleep(2)
status = requests.get(
    "http://localhost:15673/api/shovels",
    auth=("guest", "guest"),
).json()
for s in status:
    print(f"Shovel '{s['name']}': {s['state']}")

# verify the message arrived at the destination
dest = requests.get(
    "http://localhost:15674/api/queues/%2f/dest",
    auth=("guest", "guest"),
).json()
print(f"Messages in dest queue: {dest['messages']}")
```

#### set up exchange federation

```python
# pip install requests
import requests

# step 1: define an upstream on node 2 pointing to node 1
requests.put(
    "http://localhost:15674/api/parameters/federation-upstream/%2f/upstream-node1",
    json={
        "value": {
            "uri": "amqp://guest:guest@rabbitmq1:5672",
        }
    },
    auth=("guest", "guest"),
)
print("Upstream defined on node 2")

# step 2: create a policy that federates exchanges matching "federated.*"
requests.put(
    "http://localhost:15674/api/policies/%2f/federate-exchanges",
    json={
        "pattern": "^federated\\.",
        "definition": {"federation-upstream": "upstream-node1"},
        "apply-to": "exchanges",
    },
    auth=("guest", "guest"),
)
print("Federation policy created")

# step 3: declare matching exchanges on both nodes
requests.put(
    "http://localhost:15673/api/exchanges/%2f/federated.events",
    json={"type": "fanout", "durable": True},
    auth=("guest", "guest"),
)
requests.put(
    "http://localhost:15674/api/exchanges/%2f/federated.events",
    json={"type": "fanout", "durable": True},
    auth=("guest", "guest"),
)
print("Exchange 'federated.events' declared on both nodes")

# step 4: bind a queue on node 2 to the federated exchange
requests.put(
    "http://localhost:15674/api/queues/%2f/federated-sink",
    json={"durable": True},
    auth=("guest", "guest"),
)
requests.post(
    "http://localhost:15674/api/bindings/%2f/e/federated.events/q/federated-sink",
    json={"routing_key": ""},
    auth=("guest", "guest"),
)

# step 5: publish to the exchange on node 1
import time
time.sleep(3)  # give federation time to establish the link

requests.post(
    "http://localhost:15673/api/exchanges/%2f/federated.events/publish",
    json={
        "properties": {"delivery_mode": 2},
        "routing_key": "",
        "payload": "federated message",
        "payload_encoding": "string",
    },
    auth=("guest", "guest"),
)

time.sleep(2)

# step 6: verify the message arrived at node 2
result = requests.get(
    "http://localhost:15674/api/queues/%2f/federated-sink",
    auth=("guest", "guest"),
).json()
print(f"Messages in federated-sink on node 2: {result['messages']}")

# check federation link status
links = requests.get(
    "http://localhost:15674/api/federation-links",
    auth=("guest", "guest"),
).json()
for link in links:
    print(f"Federation link: {link.get('exchange', link.get('queue', '?'))} — {link['status']}")
```

## validation

### verify cluster membership

```bash
docker compose -f docker-compose.cluster.yml exec rabbitmq1 rabbitmqctl cluster_status

# all 3 nodes should appear under "Running Nodes"

# via management API
curl -s -u guest:guest http://localhost:15673/api/nodes | python3 -m json.tool
```

### verify cross-node queue access

```bash
# declare a queue on node 1
curl -s -u guest:guest -X PUT \
  -H "content-type: application/json" \
  -d '{"durable":true}' \
  http://localhost:15673/api/queues/%2f/cross-node-test

# publish from node 2 — should work (proxied to node 1)
curl -s -u guest:guest -X POST \
  -H "content-type: application/json" \
  -d '{"properties":{},"routing_key":"cross-node-test","payload":"from node 2","payload_encoding":"string"}' \
  http://localhost:15674/api/exchanges/%2f/amq.default/publish

# consume from node 3 — should work
curl -s -u guest:guest -X POST \
  -H "content-type: application/json" \
  -d '{"count":1,"ackmode":"ack_requeue_false","encoding":"auto"}' \
  http://localhost:15675/api/queues/%2f/cross-node-test/get
```

### verify shovel status

```bash
# list shovels
curl -s -u guest:guest http://localhost:15673/api/shovels | python3 -m json.tool
# look for "state": "running"

# delete a shovel when done
curl -s -u guest:guest -X DELETE \
  http://localhost:15673/api/parameters/shovel/%2f/my-shovel
```

### verify federation links

```bash
curl -s -u guest:guest http://localhost:15674/api/federation-links | python3 -m json.tool
# look for "status": "running"
```

## failure modes and tradeoffs

| failure | symptom | mitigation |
|---------|---------|------------|
| classic queue owner node goes down | queue becomes unavailable; messages inaccessible | use quorum queues for critical queues |
| network partition between nodes | split-brain; divergent state | set `cluster_partition_handling` to `pause_minority` or `autoheal` |
| clustering over WAN | frequent partitions, high latency, poor performance | use federation for WAN links; reserve clustering for LAN |
| shovel target unreachable | messages accumulate in source queue | shovel reconnects automatically; monitor shovel state via management API |
| federation link down | messages not forwarded; downstream diverges | federation reconnects automatically; monitor via `/api/federation-links` |
| too many quorum queues on 3 nodes | Raft overhead accumulates; high memory and CPU usage | monitor resource usage; consider 5 nodes for large deployments |
| using deprecated mirrored queues | `ha-mode` policies still work but with known bugs | migrate to quorum queues |

## stretch goal

1. Set up exchange federation between node 1 (upstream) and node 2 (downstream) for an exchange named `federated.orders`.
2. Bind a queue on each node to their local `federated.orders` exchange.
3. Publish a message to `federated.orders` on node 1. Verify it arrives in both the local queue on node 1 and the federated queue on node 2.
4. Stop node 1. Verify that the federation link goes down (check `/api/federation-links` on node 2). Start node 1 again and verify the link recovers automatically.
5. Set up a dynamic shovel that moves messages from a `backlog` queue on node 1 to a `processed` queue on node 3. Publish 100 messages to `backlog` and verify they all arrive in `processed`. Then delete the shovel and confirm it stops.
