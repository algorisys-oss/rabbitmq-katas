import { getChannel } from "./amqp.js";

export async function publishEvent(
  exchange: string,
  message: string,
): Promise<boolean> {
  const ch = await getChannel();
  await ch.assertExchange(exchange, "fanout", { durable: false });
  const result = ch.publish(exchange, "", Buffer.from(message));
  await ch.close();
  return result;
}

export async function subscribe(
  exchange: string,
): Promise<string | null> {
  const ch = await getChannel();
  await ch.assertExchange(exchange, "fanout", { durable: false });
  const q = await ch.assertQueue("", { exclusive: true });
  await ch.bindQueue(q.queue, exchange, "");
  const msg = await ch.get(q.queue, { noAck: true });
  await ch.close();
  return msg ? msg.content.toString() : null;
}
