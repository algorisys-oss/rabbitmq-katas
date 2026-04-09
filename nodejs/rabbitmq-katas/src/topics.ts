import { getChannel } from "./amqp.js";

export async function publishTopic(
  exchange: string,
  routingKey: string,
  message: string,
): Promise<boolean> {
  const ch = await getChannel();
  await ch.assertExchange(exchange, "topic", { durable: true });
  const result = ch.publish(exchange, routingKey, Buffer.from(message));
  await ch.close();
  return result;
}

export async function subscribePattern(
  exchange: string,
  pattern: string,
): Promise<string | null> {
  const ch = await getChannel();
  await ch.assertExchange(exchange, "topic", { durable: true });
  const q = await ch.assertQueue("", { exclusive: true });
  await ch.bindQueue(q.queue, exchange, pattern);
  const msg = await ch.get(q.queue, { noAck: true });
  await ch.close();
  return msg ? msg.content.toString() : null;
}
