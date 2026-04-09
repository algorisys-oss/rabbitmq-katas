# RabbitMQ Katas - Node.js/TypeScript Backend

Backend service for the RabbitMQ katas tutorial exercises.

## Setup

```bash
npm install
```

## Run

```bash
npm run dev    # development with hot reload
npm start      # production
npm test       # run tests
```

## Environment Variables

| Variable   | Default                | Description              |
|------------|------------------------|--------------------------|
| `AMQP_URL` | `amqp://localhost`     | RabbitMQ connection URL  |
| `PORT`     | `4000`                 | HTTP server port         |
