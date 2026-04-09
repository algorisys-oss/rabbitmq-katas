import type { Options } from "amqplib";
import { getChannel } from "./amqp.js";

export async function declare(queue: string): Promise<{ queue: string; messageCount: number }> {
  const ch = await getChannel();
  const ok = await ch.assertQueue(queue, { durable: false });
  await ch.close();
  return { queue: ok.queue, messageCount: ok.messageCount };
}

export async function declareDurable(queue: string): Promise<{ queue: string; messageCount: number }> {
  const ch = await getChannel();
  const ok = await ch.assertQueue(queue, { durable: true });
  await ch.close();
  return { queue: ok.queue, messageCount: ok.messageCount };
}

export async function declareExclusive(): Promise<{ queue: string }> {
  const ch = await getChannel();
  const ok = await ch.assertQueue("", { exclusive: true });
  await ch.close();
  return { queue: ok.queue };
}

export async function declareWithArgs(
  queue: string,
  args: Options.AssertQueue["arguments"],
): Promise<{ queue: string }> {
  const ch = await getChannel();
  const ok = await ch.assertQueue(queue, { durable: true, arguments: args });
  await ch.close();
  return { queue: ok.queue };
}

export async function deleteQueue(queue: string): Promise<{ messageCount: number }> {
  const ch = await getChannel();
  const ok = await ch.deleteQueue(queue);
  await ch.close();
  return { messageCount: ok.messageCount };
}

export async function purge(queue: string): Promise<{ messageCount: number }> {
  const ch = await getChannel();
  const ok = await ch.purgeQueue(queue);
  await ch.close();
  return { messageCount: ok.messageCount };
}
