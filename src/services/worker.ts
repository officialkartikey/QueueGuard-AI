import { Prisma } from "@prisma/client";
import { deliverWithReceipt } from "./effects.ts";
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
  const execute = registry(config.WORKER_WEBHOOK_URL);
  let failures = 0;
  while (!stop.signal.aborted) {
    const started = performance.now();
    try {
      await session(service, config, logger, stop, execute);
      if (stop.signal.aborted) return;
    } catch (error) {
      if (stop.signal.aborted || !transient(error)) throw error;
    }
    if (performance.now() - started > 30000) failures = 0;
    if (++failures > 6)
      throw new Error("Worker registration retry budget exhausted");
    const delayMs = Math.floor(
      Math.min(5000, 250 * 2 ** (failures - 1)) * (0.8 + Math.random() * 0.2),
    );
    logger.warn({ failures, delayMs }, "Retrying worker registration");
    await wait(delayMs, undefined, { signal: stop.signal }).catch((error) => {
      if (!stop.signal.aborted) throw error;
    });
  }
}
function transient(error: unknown) {
  return (
    error instanceof Prisma.PrismaClientInitializationError ||
    (error instanceof Prisma.PrismaClientKnownRequestError &&
      ["P1001", "P1002", "P1008", "P1017", "P2024", "P2028", "P2034"].includes(
        error.code,
      ))
  );
}
async function settle<T>(signal: AbortSignal, operation: () => Promise<T>) {
  for (let n = 0; ; n++) {
    signal.throwIfAborted();
    try {
      return await operation();
    } catch (error) {
      if (n >= 2 || !transient(error)) throw error;
      await wait(50 * 2 ** n, undefined, { signal });
    }
  }
}
async function session(
  service: Engine,
  config: ReturnType<typeof workerConfig>,
  logger: Logger,
  stop: AbortController,
  execute: ReturnType<typeof registry>,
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
  let lost = false;
  const active = new Set<AbortController>();
  const concurrency = config.WORKER_CONCURRENCY;
  log.info({ concurrency }, "Worker registered");
  let closing = false;
  let beating = false;
  const heartbeat = setInterval(async () => {
    if (beating || lost) return;
    beating = true;
    try {
      const count =
        await db.$executeRaw`UPDATE "Worker" SET "lastSeenAt"=clock_timestamp() WHERE id=${workerId}::uuid AND "stoppedAt" IS NULL AND "lastSeenAt">clock_timestamp()-${leaseMs} * interval '1 millisecond'`;
      if (!count) throw new Error("Stale");
    } catch {
      if (closing) return;
      log.error("Heartbeat lost");
      lost = true;
      for (const activeJob of active) activeJob.abort();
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
    active.add(controller);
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
      signal.throwIfAborted();
      context.info("Execution started");
      let result: Awaited<ReturnType<typeof execute>>;
      try {
        const perform = () =>
          execute(job.type, job.payload, {
            signal,
            rootId: job.rootId,
          });
        result =
          job.type === "webhook.deliver"
            ? await deliverWithReceipt(
                db,
                { tenantId, id: job.id, token: job.token, rootId: job.rootId },
                perform,
              )
            : await perform();
      } catch (error) {
        if (signal.aborted) throw error;
        const errorCode =
          error instanceof z.ZodError
            ? "VALIDATION"
            : error instanceof HandlerError
              ? error.code
              : "DEPENDENCY_UNAVAILABLE";

        const failed = await settle(signal, () =>
          service.fail(tenantId, job.id, workerId, {
            token: job.token,
            errorCode,
            stack:
              error instanceof Error ? error.stack?.slice(-8192) : undefined,
          }),
        );
        context.warn({ errorCode, state: failed.state }, "Execution failed");
        return;
      }
      signal.throwIfAborted();
      await settle(signal, () =>
        service.acknowledge(tenantId, job.id, workerId, job.token, { result }),
      );
      context.info("Execution succeeded");
    } catch {
      context.warn(
        { aborted: signal.aborted },
        "Execution or settlement interrupted; scheduler will reconcile",
      );
    } finally {
      active.delete(controller);
      controller.abort();
      clearTimeout(refresh);
      clearTimeout(watchdog);
    }
  }
  async function slot() {
    let backoff = 100;
    while (!stop.signal.aborted && !lost) {
      try {
        const job = await service.claim(tenantId, queueId, workerId, true);
        if (lost) return;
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
    closing = true;
    clearInterval(heartbeat);
  }
  try {
    await db.$executeRaw`UPDATE "Worker" SET "stoppedAt"=clock_timestamp() WHERE id=${workerId}::uuid AND "stoppedAt" IS NULL`;
  } catch (error) {
    if (!lost) throw error;
    log.warn("Stop marker deferred to stale worker scan");
  }
  log.info("Worker stopped");
}
