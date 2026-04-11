# rabbitmq-katas

Hands-on exercises for learning RabbitMQ — from basic publish/consume to clustering, quorum queues, and streams. Each kata introduces a concept, walks through it in the CLI and management UI, then asks you to implement it in one or more backend languages.

## prerequisites

| tool | version |
|------|---------|
| Docker with Compose v2 | `docker compose version` |
| Elixir | 1.15+ (`elixir --version`) |
| Node.js | 20+ (`node --version`) |
| Python | 3.11+ (`python3 --version`) |

## ports

| service | port |
|---------|------|
| RabbitMQ (AMQP) | 5672 |
| RabbitMQ (Management UI) | 15672 |
| PostgreSQL | 5432 |

Default management credentials: `guest` / `guest` (local only).

## database reset

```bash
# delete all queues, exchanges, bindings, users (nuclear option)
docker compose down -v

# or use the management API to delete a single queue
curl -u guest:guest -X DELETE http://localhost:15672/api/queues/%2f/my-queue
```

## project layout

```
rabbitmq-katas/
├── readme.md                   ← you are here
├── agenda.md                   ← curriculum and learning path
├── todo.md                     ← exercise completion tracker
├── docker-compose.yml          ← RabbitMQ + PostgreSQL
├── docker-compose.cluster.yml  ← 3-node cluster (kata 19)
├── docs/                       ← shared documentation
├── exercises/                  ← numbered markdown exercises
├── shared/                     ← shared helpers and fixtures
├── elixir/rabbitmq-katas/      ← Elixir backend
├── nodejs/rabbitmq-katas/      ← Node.js backend
├── python/rabbitmq-katas/      ← Python backend
└── frontend/                   ← exercise runner UI
```

## naming conventions

- files and folders: `lowercase-hyphenated`
- Elixir modules: `RabbitmqKatas.Fundamentals` (CamelCase, OTP convention)
- Node.js files: `data-structures.ts` (lowercase-hyphenated)
- Python files: `data_structures.py` (snake_case)

## frontend conventions

- SolidJS + Vite + Tailwind CSS
- no inline styles — use Tailwind utilities
- lowercase file and folder names

## curriculum

| # | topic | exercise |
|---|-------|----------|
| 01 | fundamentals | [01-fundamentals.md](exercises/01-fundamentals.md) |
| 02 | queues | [02-queues.md](exercises/02-queues.md) |
| 03 | exchanges and bindings | [03-exchanges-and-bindings.md](exercises/03-exchanges-and-bindings.md) |
| 04 | work queues | [04-work-queues.md](exercises/04-work-queues.md) |
| 05 | publish/subscribe | [05-publish-subscribe.md](exercises/05-publish-subscribe.md) |
| 06 | routing | [06-routing.md](exercises/06-routing.md) |
| 07 | topics | [07-topics.md](exercises/07-topics.md) |
| 08 | request/reply (RPC) | [08-request-reply.md](exercises/08-request-reply.md) |
| 09 | message properties | [09-message-properties.md](exercises/09-message-properties.md) |
| 10 | acknowledgments and confirms | [10-acknowledgments-and-confirms.md](exercises/10-acknowledgments-and-confirms.md) |
| 11 | dead letter exchanges | [11-dead-letter-exchanges.md](exercises/11-dead-letter-exchanges.md) |
| 12 | TTL and expiration | [12-ttl-and-expiration.md](exercises/12-ttl-and-expiration.md) |
| 13 | alternate exchanges | [13-alternate-exchanges.md](exercises/13-alternate-exchanges.md) |
| 14 | priority queues | [14-priority-queues.md](exercises/14-priority-queues.md) |
| 15 | persistence and durability | [15-persistence-and-durability.md](exercises/15-persistence-and-durability.md) |
| 16 | reliability under failure | [16-reliability-under-failure.md](exercises/16-reliability-under-failure.md) |
| 17 | quorum queues | [17-quorum-queues.md](exercises/17-quorum-queues.md) |
| 18 | streams | [18-streams.md](exercises/18-streams.md) |
| 19 | clustering and federation | [19-clustering-and-federation.md](exercises/19-clustering-and-federation.md) |
| 20 | management and observability | [20-management-and-observability.md](exercises/20-management-and-observability.md) |
| 21 | real world patterns | [21-real-world-patterns.md](exercises/21-real-world-patterns.md) |

## getting started

### 1. infrastructure

```bash
docker compose up -d
# verify RabbitMQ is running
docker compose logs rabbitmq
# open management UI
open http://localhost:15672
```

### 2. elixir backend

```bash
cd elixir/rabbitmq-katas
mix deps.get
iex -S mix
```

### 3. node.js backend

```bash
cd nodejs/rabbitmq-katas
npm install
npx tsx src/main.ts
```

### 4. python backend

```bash
cd python/rabbitmq-katas
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
python3 src/main.py
```

### 5. frontend

```bash
cd frontend
npm install
npm run dev
```

## backend configuration

| variable | default | description |
|----------|---------|-------------|
| `AMQP_URL` | `amqp://guest:guest@localhost:5672` | RabbitMQ connection URL |
| `PORT` | `4000` | HTTP server port |
| `DATABASE_URL` | `postgres://rabbitmq_katas:rabbitmq_katas@localhost:5432/rabbitmq_katas` | PostgreSQL connection (when needed) |
