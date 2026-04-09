import amqplib from "amqplib";
import { getChannel } from "./amqp.js";

export async function publishToNode(
  amqpUrl: string,
  queue: string,
  message: string,
): Promise<boolean> {
  const conn = await amqplib.connect(amqpUrl);
  const ch = await conn.createChannel();
  await ch.assertQueue(queue, { durable: true });
  const result = ch.sendToQueue(queue, Buffer.from(message), {
    persistent: true,
  });
  await ch.close();
  await conn.close();
  return result;
}

export async function setupFederation(
  upstreamQueue: string,
  downstreamQueue: string,
): Promise<boolean> {
  // Federation is configured via RabbitMQ management/policy, not AMQP protocol.
  // This stub declares both queues; actual federation requires rabbitmqctl or
  // the management HTTP API.
  const ch = await getChannel();
  await ch.assertQueue(upstreamQueue, { durable: true });
  await ch.assertQueue(downstreamQueue, { durable: true });
  await ch.close();
  return true;
}
