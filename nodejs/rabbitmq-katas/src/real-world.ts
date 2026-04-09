import { randomUUID } from "node:crypto";
import { getChannel } from "./amqp.js";

// ---------------------------------------------------------------------------
// Order Pipeline (topic exchange with DLX)
// ---------------------------------------------------------------------------

export async function setupOrderPipeline(): Promise<boolean> {
  const ch = await getChannel();

  // Main topic exchange for order events
  await ch.assertExchange("orders", "topic", { durable: true });

  // DLX for failed order processing
  await ch.assertExchange("orders.dlx", "fanout", { durable: true });
  await ch.assertQueue("orders.dead-letters", { durable: true });
  await ch.bindQueue("orders.dead-letters", "orders.dlx", "");

  // Per-stage queues bound to routing key patterns
  for (const stage of ["validation", "payment", "shipping"]) {
    const queue = `orders.${stage}`;
    await ch.assertQueue(queue, {
      durable: true,
      arguments: {
        "x-dead-letter-exchange": "orders.dlx",
      },
    });
    await ch.bindQueue(queue, "orders", `order.${stage}.#`);
  }

  await ch.close();
  return true;
}

export async function publishOrder(
  routingKey: string,
  message: string,
): Promise<boolean> {
  const ch = await getChannel();
  await ch.assertExchange("orders", "topic", { durable: true });
  const result = ch.publish("orders", routingKey, Buffer.from(message), {
    persistent: true,
  });
  await ch.close();
  return result;
}

// ---------------------------------------------------------------------------
// Notification Retry (priority queue + DLX retry loop + poison queue)
// ---------------------------------------------------------------------------

export async function setupNotificationRetry(): Promise<boolean> {
  const ch = await getChannel();

  // Retry exchange routes expired messages back to main queue
  await ch.assertExchange("notifications.retry", "direct", { durable: true });

  // Poison queue for messages that exceed max retries
  await ch.assertQueue("notifications.poison", { durable: true });

  // Retry wait queue — messages sit here until TTL expires, then DLX back
  await ch.assertQueue("notifications.retry-wait", {
    durable: true,
    arguments: {
      "x-message-ttl": 5000,
      "x-dead-letter-exchange": "notifications.retry",
      "x-dead-letter-routing-key": "notifications",
    },
  });

  // Main notifications queue with priority and DLX to retry-wait
  await ch.assertQueue("notifications", {
    durable: true,
    arguments: {
      "x-max-priority": 10,
      "x-dead-letter-exchange": "",
      "x-dead-letter-routing-key": "notifications.retry-wait",
    },
  });

  await ch.bindQueue(
    "notifications",
    "notifications.retry",
    "notifications",
  );

  await ch.close();
  return true;
}

export async function sendNotification(
  queue: string,
  message: string,
  priority: number,
): Promise<boolean> {
  const ch = await getChannel();
  const result = ch.sendToQueue(queue, Buffer.from(message), {
    priority,
    persistent: true,
  });
  await ch.close();
  return result;
}

// ---------------------------------------------------------------------------
// Image Processing (work queue with reply-to)
// ---------------------------------------------------------------------------

export async function setupImagePipeline(): Promise<boolean> {
  const ch = await getChannel();

  await ch.assertQueue("image-jobs", {
    durable: true,
    arguments: {
      "x-max-length": 1000,
    },
  });

  await ch.assertQueue("image-results", { durable: true });

  await ch.close();
  return true;
}

export async function submitImageJob(
  message: string,
  replyTo: string,
): Promise<{ correlationId: string }> {
  const ch = await getChannel();
  const correlationId = randomUUID();

  ch.sendToQueue("image-jobs", Buffer.from(message), {
    replyTo,
    correlationId,
    persistent: true,
  });

  await ch.close();
  return { correlationId };
}

// ---------------------------------------------------------------------------
// Audit Log (fanout exchange with multiple consumers including a stream)
// ---------------------------------------------------------------------------

export async function setupAuditCollector(): Promise<boolean> {
  const ch = await getChannel();

  await ch.assertExchange("audit", "fanout", { durable: true });

  // Classic queue for real-time alerting
  await ch.assertQueue("audit.alerts", { durable: true });
  await ch.bindQueue("audit.alerts", "audit", "");

  // Classic queue for analytics processing
  await ch.assertQueue("audit.analytics", { durable: true });
  await ch.bindQueue("audit.analytics", "audit", "");

  // Stream queue for long-term retention / replay
  await ch.assertQueue("audit.stream", {
    durable: true,
    arguments: {
      "x-queue-type": "stream",
    },
  });
  await ch.bindQueue("audit.stream", "audit", "");

  await ch.close();
  return true;
}

export async function publishAuditEvent(
  message: string,
): Promise<boolean> {
  const ch = await getChannel();
  const result = ch.publish("audit", "", Buffer.from(message), {
    persistent: true,
  });
  await ch.close();
  return result;
}

// ---------------------------------------------------------------------------
// Delayed Scheduler (TTL + DLX delay queues)
// ---------------------------------------------------------------------------

interface DelayTier {
  label: string;
  ttl: number;
}

const DELAY_TIERS: DelayTier[] = [
  { label: "5s", ttl: 5_000 },
  { label: "30s", ttl: 30_000 },
  { label: "60s", ttl: 60_000 },
];

export async function setupDelayedScheduler(): Promise<boolean> {
  const ch = await getChannel();

  // Target exchange receives messages after delay expires
  await ch.assertExchange("scheduled.target", "direct", { durable: true });

  // Delay tiers
  for (const { label, ttl } of DELAY_TIERS) {
    const delayQueue = `scheduled.delay.${label}`;
    await ch.assertQueue(delayQueue, {
      durable: true,
      arguments: {
        "x-message-ttl": ttl,
        "x-dead-letter-exchange": "scheduled.target",
      },
    });
  }

  // Ready queue receives messages after their delay expires
  await ch.assertQueue("scheduled.ready", { durable: true });
  await ch.bindQueue("scheduled.ready", "scheduled.target", "ready");

  await ch.close();
  return true;
}

export async function scheduleTask(
  message: string,
  delayQueue: string,
  routingKey: string,
): Promise<boolean> {
  const ch = await getChannel();
  const result = ch.sendToQueue(delayQueue, Buffer.from(message), {
    persistent: true,
    headers: {
      "x-dead-letter-routing-key": routingKey,
    },
  });
  await ch.close();
  return result;
}
