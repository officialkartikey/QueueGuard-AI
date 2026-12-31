import { PrismaClient } from "@prisma/client";
import type { Logger } from "pino";
import { createRedis } from "../adapters/redis/client.ts";
import type { StoreConfig } from "../config/stores.ts";

export function openStores(config: StoreConfig, logger: Logger) {
  const url = new URL(config.DATABASE_URL);
  for (const [key, value] of Object.entries({
    connect_timeout: "3",
    pool_timeout: "3",
    socket_timeout: "5",
  })) {
    if (!url.searchParams.has(key)) url.searchParams.set(key, value);
  }
  const db = new PrismaClient({ datasourceUrl: url.href });
  const redis = createRedis(config.REDIS_URL, logger);
  let pending: Promise<boolean> | undefined;
  async function probe() {
    if (redis.status !== "ready") return false;
    const results = await Promise.allSettled([
      db.$queryRaw`SELECT 1 FROM "Tenant" LIMIT 1`,
      redis.ping(),
    ]);
    return (
      results[0].status === "fulfilled" &&
      results[1].status === "fulfilled" &&
      results[1].value === "PONG"
    );
  }
  async function ready() {
    pending ??= probe().finally(() => {
      pending = undefined;
    });
    let timer: NodeJS.Timeout | undefined;
    try {
      return await Promise.race([
        pending,
        new Promise<false>((resolve) => {
          timer = setTimeout(() => resolve(false), 2000);
        }),
      ]);
    } finally {
      clearTimeout(timer);
    }
  }
  async function close() {
    redis.disconnect();
    await db.$disconnect();
  }
  return { db, redis, ready, close };
}
