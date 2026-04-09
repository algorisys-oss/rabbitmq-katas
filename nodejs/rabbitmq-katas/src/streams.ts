import { getChannel } from "./amqp.js";

export async function declareStream(
  queue: string,
): Promise<{ queue: string }> {
  const ch = await getChannel();
  const ok = await ch.assertQueue(queue, {
    durable: true,
    arguments: {
      "x-queue-type": "stream",
    },
  });
  await ch.close();
  return { queue: ok.queue };
}

export async function publish(
  queue: string,
  message: string,
): Promise<boolean> {
  const ch = await getChannel();
  await ch.assertQueue(queue, {
    durable: true,
    arguments: { "x-queue-type": "stream" },
  });
  const result = ch.sendToQueue(queue, Buffer.from(message));
  await ch.close();
  return result;
}

export async function consumeFromOffset(
  queue: string,
  offset: string = "first",
): Promise<string | null> {
  const ch = await getChannel();
  await ch.assertQueue(queue, {
    durable: true,
    arguments: { "x-queue-type": "stream" },
  });
  await ch.prefetch(1);
  // Streams require x-stream-offset in consume arguments
  return new Promise<string | null>((resolve) => {
    const timeout = setTimeout(async () => {
      await ch.close();
      resolve(null);
    }, 5_000);

    ch.consume(
      queue,
      (msg) => {
        if (msg) {
          clearTimeout(timeout);
          const content = msg.content.toString();
          ch.ack(msg);
          ch.close().then(() => resolve(content));
        }
      },
      {
        noAck: false,
        arguments: { "x-stream-offset": offset },
      },
    );
  });
}
