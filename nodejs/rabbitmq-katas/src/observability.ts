const MANAGEMENT_URL =
  process.env.RABBITMQ_MANAGEMENT_URL ?? "http://localhost:15672";
const MANAGEMENT_USER = process.env.RABBITMQ_USER ?? "guest";
const MANAGEMENT_PASS = process.env.RABBITMQ_PASS ?? "guest";

async function mgmtFetch(path: string): Promise<unknown> {
  const url = `${MANAGEMENT_URL}/api${path}`;
  const auth = Buffer.from(`${MANAGEMENT_USER}:${MANAGEMENT_PASS}`).toString(
    "base64",
  );
  const res = await fetch(url, {
    headers: { Authorization: `Basic ${auth}` },
  });
  if (!res.ok) {
    throw new Error(`Management API error: ${res.status} ${res.statusText}`);
  }
  return res.json();
}

export async function getOverview(): Promise<unknown> {
  return mgmtFetch("/overview");
}

export async function listQueues(): Promise<unknown> {
  return mgmtFetch("/queues");
}

export async function checkHealth(): Promise<{ status: string }> {
  try {
    await mgmtFetch("/health/checks/alarms");
    return { status: "ok" };
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    return { status: `unhealthy: ${message}` };
  }
}
