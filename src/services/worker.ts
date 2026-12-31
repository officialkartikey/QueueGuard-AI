import { setTimeout as wait } from "node:timers/promises";
import { z } from "zod";
import type { Logger } from "pino";
import { HandlerError, registry } from "../domain/handlers.ts";
import { leaseMs, type Engine } from "./queue.ts";
import type { workerConfig } from "../config/worker.ts";

type Claim = NonNullable<Awaited<ReturnType<Engine["claim"]>>>;
export async function runWorker(
  service: Engine,
  config: ReturnType<typeof workerConfig>,
  logger: Logger,
  stop: AbortController,
) {
  const { db } = service;
  const queue = await db.queue.findFirstOrThrow({
    where: {
      name: config.WORKER_QUEUE,
      tenant: { name: config.WORKER_TENANT, enabled: true },
    },
  });
  const { tenantId, id: queueId } = queue;
  const { id: workerId } = await db.worker.create({
    data: { tenantId, name: "runtime:" + queue.name },
  });
  const log = logger.child({ workerId, queueId });
  const execute = registry(config.WORKER_WEBHOOK_URL);
  const concurrency = config.WORKER_CONCURRENCY;
  log.info({ concurrency }, "Worker registered");
  let beating = false;
  const heartbeat = setInterval(async () => {
    if (beating) return;
    beating = true;
    try {
      const count =
        await db.$executeRaw`UPDATE "Worker" SET "lastSeenAt"=clock_timestamp() WHERE id=${workerId}::uuid AND "stoppedAt" IS NULL AND "lastSeenAt">clock_timestamp()-${leaseMs} * interval '1 millisecond'`;
      if (!count) throw new Error("Stale");
    } catch {
      log.error("Heartbeat lost");
      stop.abort();
      process.exitCode = 1;
    } finally {
      beating = false;
    }
  }, leaseMs / 3);

  async function run(job: Claim) {
    const context = log.child({
      jobId: job.id,
      attempt: job.attemptCount,
      handler: job.type,
    });
    const controller = new AbortController();
    const { signal } = controller;
    let watchdog: NodeJS.Timeout | undefined;
    let refresh: NodeJS.Timeout | undefined;
    async function renew() {
      const start = performance.now();
      const remaining = await service.renew(
        tenantId,
        workerId,
        job.id,
        job.token,
      );
      if (signal.aborted) return;
      const budget = Math.floor(remaining - (performance.now() - start));
      if (budget <= 0) throw new Error("Lease expired");
      clearTimeout(watchdog);
      watchdog = setTimeout(() => controller.abort(), budget);
      if (remaining === leaseMs)
        refresh = setTimeout(() => {
          renew().catch(() => controller.abort());
        }, leaseMs / 3);
    }
    try {
      await renew();
      context.info("Execution started");
      let result: Awaited<ReturnType<typeof execute>>;
      try {
        result = await execute(job.type, job.payload, {
          signal,
          rootId: job.rootId,
        });
      } catch (error) {
        if (signal.aborted) throw error;
        const errorCode =
          error instanceof z.ZodError
            ? "VALIDATION"
            : error instanceof HandlerError
              ? error.code
              : "DEPENDENCY_UNAVAILABLE";

        const failed = await service.fail(tenantId, job.id, workerId, {
          token: job.token,
          errorCode,
          stack: error instanceof Error ? error.stack?.slice(-8192) : undefined,
        });
        context.warn({ errorCode, state: failed.state }, "Execution failed");
        return;
      }
      signal.throwIfAborted();
      await service.acknowledge(tenantId, job.id, workerId, job.token, {
        result,
      });
      context.info("Execution succeeded");
    } catch {
      context.warn(
        { aborted: signal.aborted },
        "Execution or settlement interrupted; scheduler will reconcile",
      );
    } finally {
      controller.abort();
      clearTimeout(refresh);
      clearTimeout(watchdog);
    }
  }
  async function slot() {
    let backoff = 100;
    while (!stop.signal.aborted) {
      try {
        const job = await service.claim(tenantId, queueId, workerId, true);
        if (job) {
          backoff = 100;
          await run(job);
          continue;
        }
      } catch {
        log.warn("Claim unavailable");
      }
      await wait(backoff + Math.random() * 100);
      backoff = Math.min(1000, backoff * 2);
    }
  }
  try {
    await Promise.all(Array.from({ length: concurrency }, slot));
  } finally {
    clearInterval(heartbeat);
    await db.$executeRaw`UPDATE "Worker" SET "stoppedAt"=clock_timestamp() WHERE id=${workerId}::uuid AND "stoppedAt" IS NULL`;
    log.info("Worker stopped");
  }
}
