import { createServer, connect, type Socket } from "node:net";
import { once } from "node:events";

// Only test clients point here. No service is stopped and no traffic is logged.
export async function localLink(target: string) {
  const url = new URL(target);
  if (
    process.env.NODE_ENV === "production" ||
    process.env.npm_lifecycle_event !== "test:faults" ||
    !["127.0.0.1", "localhost"].includes(url.hostname) ||
    !["postgres:", "postgresql:", "redis:"].includes(url.protocol) ||
    url.search
  )
    throw new Error("Expected local fault test stores");
  const port = Number(url.port || (url.protocol === "redis:" ? 6379 : 5432));
  let online = true;
  const sockets = new Set<Socket>();
  const server = createServer((client) => {
    if (!online) {
      client.destroy();
      return;
    }
    const upstream = connect(port, "127.0.0.1");
    const close = () => {
      client.destroy();
      upstream.destroy();
      sockets.delete(client);
      sockets.delete(upstream);
    };
    for (const socket of [client, upstream]) {
      sockets.add(socket);
      socket.on("error", close);
      socket.on("close", close);
    }
    client.pipe(upstream).pipe(client);
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const address = server.address();
  if (!address || typeof address === "string")
    throw new Error("Expected TCP port");
  url.hostname = "127.0.0.1";
  url.port = String(address.port);
  function cut() {
    online = false;
    for (const socket of sockets) socket.destroy();
  }
  return {
    url: url.href,
    cut,
    restore() {
      online = true;
    },
    async close() {
      cut();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}
