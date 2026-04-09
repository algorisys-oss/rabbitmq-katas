import { getChannel, getConnection } from "./amqp.js";

export async function publishReliable(
  queue: string,
  message: string,
): Promise<boolean> {
  const conn = await getConnection();
  const ch = await conn.createConfirmChannel();
  await ch.assertQueue(queue, { durable: true });
  return new Promise<boolean>((resolve, reject) => {
    ch.sendToQueue(
      queue,
      Buffer.from(message),
      { persistent: true },
      (err) => {
        ch.close().then(() => {
          if (err) reject(err);
          else resolve(true);
        });
      },
    );
  });
}

export async function consumeIdempotent(
  queue: string,
): Promise<{ content: string; messageId: string | undefined } | null> {
  const ch = await getChannel();
  await ch.assertQueue(queue, { durable: true });
  const msg = await ch.get(queue, { noAck: false });
  if (msg) {
    const result = {
      content: msg.content.toString(),
      messageId: msg.properties.messageId as string | undefined,
    };
    ch.ack(msg);
    await ch.close();
    return result;
  }
  await ch.close();
  return null;
}
