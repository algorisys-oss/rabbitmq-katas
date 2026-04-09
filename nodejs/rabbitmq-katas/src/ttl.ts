import { getChannel } from "./amqp.js";

export async function publishWithTtl(
  queue: string,
  message: string,
  ttlMs: number,
): Promise<boolean> {
  const ch = await getChannel();
  await ch.assertQueue(queue, { durable: true });
  const result = ch.sendToQueue(queue, Buffer.from(message), {
    expiration: String(ttlMs),
  });
  await ch.close();
  return result;
}

export async function declareWithTtl(
  queue: string,
  ttlMs: number,
): Promise<{ queue: string }> {
  const ch = await getChannel();
  const ok = await ch.assertQueue(queue, {
    durable: true,
    arguments: {
      "x-message-ttl": ttlMs,
    },
  });
  await ch.close();
  return { queue: ok.queue };
}
