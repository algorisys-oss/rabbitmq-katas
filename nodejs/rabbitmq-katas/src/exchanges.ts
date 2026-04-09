import { getChannel } from "./amqp.js";

export async function declareDirect(exchange: string): Promise<{ exchange: string }> {
  const ch = await getChannel();
  await ch.assertExchange(exchange, "direct", { durable: true });
  await ch.close();
  return { exchange };
}

export async function declareFanout(exchange: string): Promise<{ exchange: string }> {
  const ch = await getChannel();
  await ch.assertExchange(exchange, "fanout", { durable: true });
  await ch.close();
  return { exchange };
}

export async function declareTopic(exchange: string): Promise<{ exchange: string }> {
  const ch = await getChannel();
  await ch.assertExchange(exchange, "topic", { durable: true });
  await ch.close();
  return { exchange };
}

export async function declareHeaders(exchange: string): Promise<{ exchange: string }> {
  const ch = await getChannel();
  await ch.assertExchange(exchange, "headers", { durable: true });
  await ch.close();
  return { exchange };
}

export async function bind(
  queue: string,
  exchange: string,
  routingKey: string,
): Promise<boolean> {
  const ch = await getChannel();
  await ch.bindQueue(queue, exchange, routingKey);
  await ch.close();
  return true;
}

export async function unbind(
  queue: string,
  exchange: string,
  routingKey: string,
): Promise<boolean> {
  const ch = await getChannel();
  await ch.unbindQueue(queue, exchange, routingKey);
  await ch.close();
  return true;
}
