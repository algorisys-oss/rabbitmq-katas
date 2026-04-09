import { getChannel, getConnection } from "./amqp.js";

export async function publishConfirmed(
  queue: string,
  message: string,
): Promise<boolean> {
  const conn = await getConnection();
  const ch = await conn.createConfirmChannel();
  await ch.assertQueue(queue, { durable: true });
  return new Promise<boolean>((resolve, reject) => {
    ch.sendToQueue(queue, Buffer.from(message), {}, (err) => {
      ch.close().then(() => {
        if (err) reject(err);
        else resolve(true);
      });
    });
  });
}

export async function consumeWithAck(
  queue: string,
): Promise<string | null> {
  const ch = await getChannel();
  await ch.assertQueue(queue, { durable: true });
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
