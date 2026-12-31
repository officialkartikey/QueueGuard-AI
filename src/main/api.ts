import { analysisOptions } from "../adapters/analysis-provider.ts";
import { engine } from "../services/queue.ts";
import { pino } from "pino";
import { createApp } from "../adapters/http/app.ts";
import { readConfig } from "../config/env.ts";
import { readStores } from "../config/stores.ts";
import { openStores } from "./stores.ts";
const config = readConfig(process.env);
const logger = pino({ level: config.LOG_LEVEL });
const stores = openStores(readStores(process.env), logger);
let draining = false;
const service = engine(
  stores.db,
  stores.redis,
  logger,
  undefined,
  config.DLQ_RETENTION_DAYS,
  config.QUEUE_MAX_ACTIVE,
);
let running: Promise<void> | undefined;
let dispatching: Promise<void> | undefined;
const scheduler = setInterval(() => {
  if (!running)
    running = service
      .advanceDue()
      .catch(() => logger.error("Queue maintenance failed"))
      .finally(() => {
        running = undefined;
      });
  if (!dispatching)
    dispatching = service
      .reconcile()
      .catch(() => logger.error("Queue projection failed"))
      .finally(() => {
        dispatching = undefined;
      });
}, 500);
const app = createApp(
  config,
  logger,
  async () => !draining && (await stores.ready()) && !draining,
  service,
  analysisOptions(process.env, stores.redis),
);
const server = app.listen(config.PORT);
server.once("listening", () => logger.info({ port: config.PORT }, "Listening"));
server.on("error", (error) => {
  logger.fatal({ err: error }, "Server failure");
  process.exitCode = 1;
  shutdown("server error");
});
function shutdown(signal: string) {
  if (draining) return;
  draining = true;
  clearInterval(scheduler);
  logger.info({ signal }, "Draining");
  const timer = setTimeout(() => {
    logger.warn("Shutdown deadline reached");
    server.closeAllConnections();
    stores.redis.disconnect();
    process.exit(1);
  }, config.SHUTDOWN_TIMEOUT_MS);
  timer.unref();
  server.close((error) => {
    if (error) {
      logger.error({ err: error }, "Shutdown failed");
      process.exitCode = 1;
    }
    Promise.all([running, dispatching])
      .then(() => stores.close())
      .then(() => logger.info("Closed"))
      .catch(() => {
        logger.error("Store shutdown failed");
        process.exitCode = 1;
      })
      .finally(() => clearTimeout(timer));
  });
}
process.on("SIGTERM", shutdown);
process.on("SIGINT", shutdown);
