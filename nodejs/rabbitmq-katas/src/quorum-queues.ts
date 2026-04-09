import { getChannel } from "./amqp.js";

export async function declareQuorum(
  queue: string,
): Promise<{ queue: string }> {
  const ch = await getChannel();
  const ok = await ch.assertQueue(queue, {
    durable: true,
    arguments: {
      "x-queue-type": "quorum",
    },
  });
  await ch.close();
  return { queue: ok.queue };
}

export async function publish(
  queue: string,
  message: string,
): Promise<boolean> {
  const ch = await getChannel();
  await ch.assertQueue(queue, {
    durable: true,
    arguments: { "x-queue-type": "quorum" },
  });
  const result = ch.sendToQueue(queue, Buffer.from(message), {
    persistent: true,
  });
  await ch.close();
  return result;
}

export async function consume(queue: string): Promise<string | null> {
  const ch = await getChannel();
  await ch.assertQueue(queue, {
    durable: true,
    arguments: { "x-queue-type": "quorum" },
  });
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
