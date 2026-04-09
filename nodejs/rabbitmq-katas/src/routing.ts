import { getChannel } from "./amqp.js";

export async function publishWithKey(
  exchange: string,
  routingKey: string,
  message: string,
): Promise<boolean> {
  const ch = await getChannel();
  await ch.assertExchange(exchange, "direct", { durable: true });
  const result = ch.publish(exchange, routingKey, Buffer.from(message));
  await ch.close();
  return result;
}

export async function bindWithKey(
  queue: string,
  exchange: string,
  routingKey: string,
): Promise<boolean> {
  const ch = await getChannel();
  await ch.assertQueue(queue, { durable: true });
  await ch.assertExchange(exchange, "direct", { durable: true });
  await ch.bindQueue(queue, exchange, routingKey);
  await ch.close();
  return true;
}

export async function consumeRouted(queue: string): Promise<string | null> {
  const ch = await getChannel();
  await ch.assertQueue(queue, { durable: true });
  const msg = await ch.get(queue, { noAck: true });
  await ch.close();
  return msg ? msg.content.toString() : null;
}
