import { getChannel } from "./amqp.js";

export async function setupDlx(
  queue: string,
  dlxExchange: string,
  dlQueue: string,
): Promise<boolean> {
  const ch = await getChannel();
  await ch.assertExchange(dlxExchange, "fanout", { durable: true });
  await ch.assertQueue(dlQueue, { durable: true });
  await ch.bindQueue(dlQueue, dlxExchange, "");
  await ch.assertQueue(queue, {
    durable: true,
    arguments: {
      "x-dead-letter-exchange": dlxExchange,
    },
  });
  await ch.close();
  return true;
}

export async function consumeDeadLetters(
  dlQueue: string,
): Promise<string | null> {
  const ch = await getChannel();
  await ch.assertQueue(dlQueue, { durable: true });
  const msg = await ch.get(dlQueue, { noAck: true });
  await ch.close();
  return msg ? msg.content.toString() : null;
}
