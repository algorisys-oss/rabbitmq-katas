import { getChannel } from "./amqp.js";

export async function publishPersistent(
  queue: string,
  message: string,
): Promise<boolean> {
  const ch = await getChannel();
  await ch.assertQueue(queue, { durable: true });
  const result = ch.sendToQueue(queue, Buffer.from(message), {
    persistent: true,
  });
  await ch.close();
  return result;
}

export async function declareDurableQueue(
  queue: string,
): Promise<{ queue: string; messageCount: number }> {
  const ch = await getChannel();
  const ok = await ch.assertQueue(queue, { durable: true });
  await ch.close();
  return { queue: ok.queue, messageCount: ok.messageCount };
}
