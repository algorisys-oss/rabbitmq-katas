// Playground module for ad-hoc RabbitMQ experimentation.
// Add your own functions here and call them via the API.

import { getChannel } from "./amqp.js";

export async function run(): Promise<string> {
  const ch = await getChannel();
  // experiment here
  await ch.close();
  return "playground executed";
}
