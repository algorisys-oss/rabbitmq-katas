import amqplib, { type Connection, type Channel } from "amqplib";

const AMQP_URL = process.env.AMQP_URL ?? "amqp://localhost";

let connection: Connection | null = null;

export async function getConnection(): Promise<Connection> {
  if (connection) {
    return connection;
  }
  connection = await amqplib.connect(AMQP_URL);
  connection.on("error", (err) => {
    console.error("AMQP connection error:", err.message);
    connection = null;
  });
  connection.on("close", () => {
    console.log("AMQP connection closed");
    connection = null;
  });
  return connection;
}

export async function getChannel(): Promise<Channel> {
  const conn = await getConnection();
  return conn.createChannel();
}

export async function closeConnection(): Promise<void> {
  if (connection) {
    await connection.close();
    connection = null;
  }
}
