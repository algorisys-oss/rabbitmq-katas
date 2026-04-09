import { getChannel } from "./amqp.js";

export async function setupAlternate(
  exchange: string,
  alternateExchange: string,
  unroutableQueue: string,
): Promise<boolean> {
  const ch = await getChannel();
  await ch.assertExchange(alternateExchange, "fanout", { durable: true });
  await ch.assertQueue(unroutableQueue, { durable: true });
  await ch.bindQueue(unroutableQueue, alternateExchange, "");
  await ch.assertExchange(exchange, "direct", {
    durable: true,
    arguments: {
      "alternate-exchange": alternateExchange,
    },
  });
  await ch.close();
  return true;
}

export async function consumeUnroutable(
  unroutableQueue: string,
): Promise<string | null> {
  const ch = await getChannel();
  await ch.assertQueue(unroutableQueue, { durable: true });
  const msg = await ch.get(unroutableQueue, { noAck: true });
  await ch.close();
  return msg ? msg.content.toString() : null;
}
