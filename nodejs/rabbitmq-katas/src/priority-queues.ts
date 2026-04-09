import { getChannel } from "./amqp.js";

export async function declarePriority(
  queue: string,
  maxPriority: number = 10,
): Promise<{ queue: string }> {
  const ch = await getChannel();
  const ok = await ch.assertQueue(queue, {
    durable: true,
    arguments: {
      "x-max-priority": maxPriority,
    },
  });
  await ch.close();
  return { queue: ok.queue };
}

export async function publishWithPriority(
  queue: string,
  message: string,
  priority: number,
): Promise<boolean> {
  const ch = await getChannel();
  await ch.assertQueue(queue, {
    durable: true,
    arguments: { "x-max-priority": 10 },
  });
  const result = ch.sendToQueue(queue, Buffer.from(message), { priority });
  await ch.close();
  return result;
}
