import type { FastifyInstance } from "fastify";

const modules: Record<string, () => Promise<Record<string, unknown>>> = {
  fundamentals: () => import("./fundamentals.js"),
  queues: () => import("./queues.js"),
  exchanges: () => import("./exchanges.js"),
  "work-queues": () => import("./work-queues.js"),
  "pub-sub": () => import("./pub-sub.js"),
  routing: () => import("./routing.js"),
  topics: () => import("./topics.js"),
  rpc: () => import("./rpc.js"),
  "message-properties": () => import("./message-properties.js"),
  acknowledgments: () => import("./acknowledgments.js"),
  "dead-letter": () => import("./dead-letter.js"),
  ttl: () => import("./ttl.js"),
  "alternate-exchange": () => import("./alternate-exchange.js"),
  "priority-queues": () => import("./priority-queues.js"),
  persistence: () => import("./persistence.js"),
  reliability: () => import("./reliability.js"),
  "quorum-queues": () => import("./quorum-queues.js"),
  streams: () => import("./streams.js"),
  clustering: () => import("./clustering.js"),
  observability: () => import("./observability.js"),
  playground: () => import("./playground.js"),
};

export async function router(app: FastifyInstance) {
  app.get("/api/ping", async () => ({ pong: true }));

  app.get<{ Params: { kata: string; action: string } }>(
    "/api/:kata/:action",
    async (request, reply) => {
      const { kata, action } = request.params;
      return dispatch(kata, action, {}, reply);
    },
  );

  app.post<{ Params: { kata: string; action: string } }>(
    "/api/:kata/:action",
    async (request, reply) => {
      const { kata, action } = request.params;
      const body = (request.body as Record<string, unknown>) ?? {};
      return dispatch(kata, action, body, reply);
    },
  );
}

async function dispatch(
  kata: string,
  action: string,
  params: Record<string, unknown>,
  reply: { code: (n: number) => { send: (body: unknown) => void } },
) {
  const loader = modules[kata];
  if (!loader) {
    return reply.code(404).send({ error: `Unknown kata: ${kata}` });
  }

  const mod = await loader();
  const fn = mod[action];
  if (typeof fn !== "function") {
    return reply.code(404).send({ error: `Unknown action: ${kata}/${action}` });
  }

  try {
    const result = await (fn as (...args: unknown[]) => Promise<unknown>)(
      ...Object.values(params),
    );
    return { ok: true, result };
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    return reply.code(500).send({ error: message });
  }
}
