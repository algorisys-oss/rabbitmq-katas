# RabbitMQ Katas - Elixir Backend

Elixir backend for the RabbitMQ katas project. Uses the `amqp` library for RabbitMQ and Bandit + Plug for the HTTP server.

## Setup

```bash
mix deps.get
iex -S mix
```

## Environment Variables

| Variable   | Default                              | Description            |
|------------|--------------------------------------|------------------------|
| `AMQP_URL` | `amqp://guest:guest@localhost:5672`  | RabbitMQ connection URL |
| `PORT`     | `4000`                               | HTTP server port        |

## Running

```bash
# Development
iex -S mix

# With custom settings
AMQP_URL=amqp://user:pass@rabbitmq:5672 PORT=8080 iex -S mix
```

## API

- `GET /api/ping` - Health check / RabbitMQ connectivity test
- `GET /api/:kata/:action` - Execute a kata exercise
- `POST /api/:kata/:action` - Execute a kata exercise with JSON body params
