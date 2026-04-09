import { randomUUID } from "node:crypto";
import { getChannel } from "./amqp.js";

export async function call(
  queue: string,
  payload: string,
): Promise<string> {
  const ch = await getChannel();
  const replyQueue = await ch.assertQueue("", { exclusive: true });
  const correlationId = randomUUID();

  return new Promise<string>((resolve, reject) => {
    const timeout = setTimeout(async () => {
      await ch.close();
      reject(new Error("RPC timeout"));
    }, 10_000);

    ch.consume(
      replyQueue.queue,
      (msg) => {
        if (msg && msg.properties.correlationId === correlationId) {
          clearTimeout(timeout);
          const result = msg.content.toString();
          ch.close().then(() => resolve(result));
        }
      },
      { noAck: true },
    );

    ch.sendToQueue(queue, Buffer.from(payload), {
      correlationId,
      replyTo: replyQueue.queue,
    });
  });
}

export async function startServer(
  queue: string,
  handler: (input: string) => string = (input) => input.toUpperCase(),
): Promise<{ consumerTag: string }> {
  const ch = await getChannel();
  await ch.assertQueue(queue, { durable: false });
  await ch.prefetch(1);

  const { consumerTag } = await ch.consume(queue, (msg) => {
    if (!msg) return;
    const input = msg.content.toString();
    const result = handler(input);
    ch.sendToQueue(msg.properties.replyTo, Buffer.from(result), {
      correlationId: msg.properties.correlationId,
    });
    ch.ack(msg);
  });

  return { consumerTag };
}
