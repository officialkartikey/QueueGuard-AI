import { pino } from "pino";
import { readConfig } from "../config/env.ts";
import { readStores } from "../config/stores.ts";
import { workerConfig } from "../config/worker.ts";
import { engine } from "../services/queue.ts";
import { runWorker } from "../services/worker.ts";
import { openStores } from "./stores.ts";

const config = readConfig(process.env);
const worker = workerConfig(process.env);
const logger = pino({ level: config.LOG_LEVEL });
const stores = openStores(readStores(process.env), logger);
const stop = new AbortController();
let timer: NodeJS.Timeout | undefined;
stop.signal.addEventListener("abort", () => {
  logger.info("Draining worker");
  timer = setTimeout(() => {
    logger.warn("Drain deadline reached");
    process.exit(1);
  }, config.SHUTDOWN_TIMEOUT_MS);
  timer.unref();
});
process.on("SIGINT", () => stop.abort());
process.on("SIGTERM", () => stop.abort());
process.on("message", (message) => {
  if (message === "shutdown") stop.abort();
});
try {
  await runWorker(
    engine(stores.db, stores.redis, logger),
    worker,
    logger,
    stop,
  );
} catch {
  logger.error(
    "Worker startup or shutdown failed; check stores and queue configuration",
  );
  process.exitCode = 1;
} finally {
  await stores.close();
  clearTimeout(timer);
  if (process.connected) process.disconnect();
}
