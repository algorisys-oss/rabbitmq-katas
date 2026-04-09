import { getChannel } from "./amqp.js";

export async function publishTask(
  queue: string,
  task: string,
): Promise<boolean> {
  const ch = await getChannel();
  await ch.assertQueue(queue, { durable: true });
  const result = ch.sendToQueue(queue, Buffer.from(task), {
    persistent: true,
  });
  await ch.close();
  return result;
}

export async function startWorker(
  queue: string,
  prefetch: number = 1,
): Promise<string | null> {
  const ch = await getChannel();
  await ch.assertQueue(queue, { durable: true });
  await ch.prefetch(prefetch);
  const msg = await ch.get(queue, { noAck: false });
  if (msg) {
    const content = msg.content.toString();
    ch.ack(msg);
    await ch.close();
    return content;
  }
  await ch.close();
  return null;
}
