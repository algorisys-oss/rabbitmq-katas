# agenda

21 exercises that build from first principles to production-grade RabbitMQ usage.

## path

### foundations (01–03)

| # | title | focus |
|---|-------|-------|
| 01 | fundamentals | connections, channels, basic publish and consume, the AMQP model |
| 02 | queues | declaration, durability, auto-delete, exclusive, arguments, queue properties |
| 03 | exchanges and bindings | direct, fanout, topic, headers — exchange types and binding rules |

### messaging patterns (04–08)

| # | title | focus |
|---|-------|-------|
| 04 | work queues | round-robin dispatch, fair dispatch with prefetch, competing consumers |
| 05 | publish/subscribe | fanout exchange, temporary queues, broadcast to all consumers |
| 06 | routing | direct exchange, binding keys, selective message consumption |
| 07 | topics | topic exchange, wildcards (`*` and `#`), hierarchical routing |
| 08 | request/reply (RPC) | correlation IDs, reply-to queues, timeout handling, async RPC |

### message lifecycle (09–12)

| # | title | focus |
|---|-------|-------|
| 09 | message properties | headers, priority, expiration, content-type, delivery-mode, app-id |
| 10 | acknowledgments and confirms | manual ack, nack, reject, requeue, publisher confirms, confirm-select |
| 11 | dead letter exchanges | DLX configuration, retry with backoff, poison message handling |
| 12 | TTL and expiration | per-message TTL, per-queue TTL, queue expiry (x-expires), lazy expiration |

### advanced queue features (13–15)

| # | title | focus |
|---|-------|-------|
| 13 | alternate exchanges | capturing unroutable messages, safety nets for lost messages |
| 14 | priority queues | x-max-priority, message ordering under priority, tradeoffs and limits |
| 15 | persistence and durability | durable queues, persistent messages, lazy queues, fsync guarantees |

### production concerns (16–20)

| # | title | focus |
|---|-------|-------|
| 16 | reliability under failure | network partitions, node crashes, retries, idempotency, at-least-once delivery |
| 17 | quorum queues | Raft consensus, replicated queues, poison pill handling, memory limits |
| 18 | streams | RabbitMQ 3.9+ streams, offset tracking, replay, large fan-out |
| 19 | clustering and federation | multi-node clusters, shovel plugin, federated exchanges and queues |
| 20 | management and observability | HTTP API, Prometheus metrics, alarms, flow control, tracing with firehose |

### real-world patterns (21)

| # | title | focus |
|---|-------|-------|
| 21 | real-world patterns | order pipeline, notification retry, image processing, audit log collector, delayed task scheduler |

## teaching format (per exercise)

1. learning objective
2. technical explanation with diagrams (where helpful)
3. getting started — `rabbitmqctl` / management UI exploration
4. live coding — implement in Elixir, Node.js, and Python
5. validation — observable success criteria
6. failure modes and tradeoffs
7. stretch goal
