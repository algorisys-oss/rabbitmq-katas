import Fastify from "fastify";
import cors from "@fastify/cors";
import { router } from "./router.js";
import { closeConnection } from "./amqp.js";

const PORT = parseInt(process.env.PORT ?? "4000", 10);

const app = Fastify({ logger: true });

await app.register(cors);
await app.register(router);

const shutdown = async () => {
  await app.close();
  await closeConnection();
  process.exit(0);
};

process.on("SIGINT", shutdown);
process.on("SIGTERM", shutdown);

try {
  await app.listen({ port: PORT, host: "0.0.0.0" });
  console.log(`Server listening on port ${PORT}`);
} catch (err) {
  app.log.error(err);
  process.exit(1);
}
