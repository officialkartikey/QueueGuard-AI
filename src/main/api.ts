import { pino } from "pino";
import { createApp } from "../adapters/http/app.ts";
import { readConfig } from "../config/env.ts";

const config = readConfig(process.env);
const logger = pino({ level: config.LOG_LEVEL });
let draining = false;
const app = createApp(config, logger, () => !draining);
const server = app.listen(config.PORT);
server.once("listening", () => logger.info({ port: config.PORT }, "Listening"));
server.on("error", (error) => {
  logger.fatal({ err: error }, "Server failure");
  process.exitCode = 1;
});
function shutdown(signal: string) {
  if (draining) return;
  draining = true;
  logger.info({ signal }, "Draining");
  const timer = setTimeout(() => {
    logger.warn("Shutdown deadline reached");
    process.exitCode = 1;
    server.closeAllConnections();
  }, config.SHUTDOWN_TIMEOUT_MS);
  timer.unref();
  server.close((error) => {
    clearTimeout(timer);
    if (error) {
      logger.error({ err: error }, "Shutdown failed");
      process.exitCode = 1;
    } else logger.info("Closed");
  });
}
process.on("SIGTERM", shutdown);
process.on("SIGINT", shutdown);
