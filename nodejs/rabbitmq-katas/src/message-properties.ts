import type { Options } from "amqplib";
import { getChannel } from "./amqp.js";

export async function publishWithProps(
  queue: string,
  message: string,
  props: Options.Publish,
): Promise<boolean> {
  const ch = await getChannel();
  await ch.assertQueue(queue, { durable: true });
  const result = ch.sendToQueue(queue, Buffer.from(message), props);
  await ch.close();
  return result;
}

export async function consumeWithProps(
  queue: string,
): Promise<{ content: string; properties: Record<string, unknown> } | null> {
  const ch = await getChannel();
  await ch.assertQueue(queue, { durable: true });
  const msg = await ch.get(queue, { noAck: true });
  await ch.close();
  if (!msg) return null;
  return {
    content: msg.content.toString(),
    properties: msg.properties as unknown as Record<string, unknown>,
  };
}
