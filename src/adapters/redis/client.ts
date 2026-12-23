import { Redis } from "ioredis";
import type { Logger } from "pino";
export function createRedis(url: string, logger: Logger) {
  const client = new Redis(url, {
    connectTimeout: 2000,
    commandTimeout: 1500,
    enableOfflineQueue: false,
    maxRetriesPerRequest: 0,
    autoResendUnfulfilledCommands: false,
    retryStrategy(times) {
      return Math.floor(
        (0.5 + Math.random() / 2) *
          Math.min(10000, 200 * 2 ** Math.min(times, 6)),
      );
    },
  });
  client.on("error", () => logger.warn("Redis connection error"));
  client.on("ready", () => logger.info("Redis ready"));
  client.on("reconnecting", (delay: number) =>
    logger.warn({ delay }, "Redis reconnecting"),
  );
  return client;
}
