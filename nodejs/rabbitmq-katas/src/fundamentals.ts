import { getChannel } from "./amqp.js";

export async function publish(
  queue: string,
  message: string,
): Promise<boolean> {
  const ch = await getChannel();
  await ch.assertQueue(queue, { durable: true });
  const result = ch.sendToQueue(queue, Buffer.from(message));
  await ch.close();
  return result;
}

export async function consume(queue: string): Promise<string | null> {
  const ch = await getChannel();
  await ch.assertQueue(queue, { durable: true });
  const msg = await ch.get(queue, { noAck: true });
  await ch.close();
  return msg ? msg.content.toString() : null;
}

export async function listQueues(): Promise<string[]> {
  // RabbitMQ management API would be needed for full listing.
  // This stub returns an empty array; extend via HTTP management plugin.
  return [];
}
