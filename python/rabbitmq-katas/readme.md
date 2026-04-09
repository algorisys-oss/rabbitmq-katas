# RabbitMQ Katas - Python Backend

## Setup

```bash
cd python/rabbitmq-katas
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python3 src/main.py
```

## Environment Variables

- `AMQP_URL` — RabbitMQ connection URL (default: `amqp://guest:guest@localhost:5672`)
- `PORT` — HTTP server port (default: `4000`)
