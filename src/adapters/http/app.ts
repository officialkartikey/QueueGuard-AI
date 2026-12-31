import type { AnalysisOptions } from "../analysis-provider.ts";
import type { Engine } from "../../services/queue.ts";
import { routes } from "./routes.ts";
import express from "express";
import cors from "cors";
import helmet from "helmet";
import { randomUUID } from "node:crypto";
import type { Logger } from "pino";
import type { Config } from "../../config/env.ts";
import { handleErrors, NotFoundError, NotReadyError } from "./errors.ts";

export function createApp(
  config: Config,
  logger: Logger,
  isReady: () => boolean | Promise<boolean>,
  service?: Engine,
  options: AnalysisOptions = { timeoutMs: 5000 },
) {
  const app = express();
  app.disable("x-powered-by");
  app.use((req, res, next) => {
    const incoming = req.get("X-Request-ID");
    const requestId =
      incoming && /^[A-Za-z0-9_-]{1,64}$/.test(incoming)
        ? incoming
        : randomUUID();
    res.setHeader("X-Request-ID", requestId);
    res.setHeader("Cache-Control", "no-store");
    const start = performance.now();
    res.once("close", () =>
      logger.info(
        {
          requestId,
          method: req.method,
          status: res.statusCode,
          completed: res.writableFinished,
          durationMs: performance.now() - start,
        },
        "HTTP request",
      ),
    );
    next();
  });
  app.use(helmet());
  app.use(
    cors({ origin: config.CORS_ORIGINS, exposedHeaders: ["X-Request-ID"] }),
  );
  app.use(express.json({ limit: "64kb" }));
  app.get(["/health", "/livez", "/readyz"], async (req, res) => {
    const ready = req.path.toLowerCase().replace(/\/$/, "") === "/readyz";
    if (ready && !(await isReady())) throw new NotReadyError();
    res.json({
      success: true,
      data: { status: ready ? "ready" : "ok" },
      requestId: res.getHeader("X-Request-ID"),
    });
  });
  if (service) app.use("/v1", routes(service, config.DLQ_BULK_LIMIT, options));
  app.use((_req, _res, next) => next(new NotFoundError()));
  app.use(handleErrors(logger));
  return app;
}
