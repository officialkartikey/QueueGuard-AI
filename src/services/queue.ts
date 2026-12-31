import { circuit } from "../domain/circuit.ts";
import { lockCapacity, requireCapacity } from "./admission.ts";
import { deadLetters } from "./dead-letters.ts";
import { diagnostic, redact } from "../domain/dead-letter.ts";
import { retryDelay, type Failure } from "../domain/retry.ts";
import { randomUUID } from "node:crypto";
import type { Job, JobState, Prisma, PrismaClient } from "@prisma/client";
import type { Redis } from "ioredis";
import type { Logger } from "pino";
import { projection } from "../adapters/redis/queue.ts";
import { repositories } from "../adapters/postgres/repositories.ts";
import { NotFoundError, NotReadyError } from "../adapters/http/errors.ts";
import {
  requireTransition,
  summary,
  fingerprint,
  conflict,
  type Submission,
} from "../domain/queue.ts";

export const leaseMs = 6000;
type Tx = Prisma.TransactionClient;
async function databaseClock(tx: Tx) {
  const [row] = await tx.$queryRaw<
    { now: Date }[]
  >`SELECT clock_timestamp() AS now`;
  return row!.now;
}
async function lockJob(tx: Tx, tenant: string, id: string) {
  await tx.$queryRaw`SELECT id FROM "Job" WHERE id=${id}::uuid AND "tenantId"=${tenant}::uuid FOR UPDATE`;
  const job = await repositories(tx, tenant).job(id);
  if (!job) throw new NotFoundError();
  return job;
}
async function record(tx: Tx, j: Job, details: Prisma.InputJsonObject = {}) {
  await repositories(tx, j.tenantId).appendEvent(j.id, j.version, j.state, {
    ...details,
    state: j.state,
  });
  return j;
}
async function move(
  tx: Tx,
  j: Job,
  state: JobState,
  fields: Prisma.JobUpdateInput,
  details: Prisma.InputJsonObject = {},
) {
  requireTransition(j.state, state);
  return record(
    tx,
    await tx.job.update({
      where: { id: j.id, version: j.version },
      data: { ...fields, state, version: { increment: 1 } },
    }),
    details,
  );
}
export function engine(
  db: PrismaClient,
  redis: Redis,
  logger: Logger,
  clock = databaseClock,
  retentionDays = 30,
  capacity = 10000,
) {
  const cache = projection(redis);
  const eager = circuit(2, 3000);
  async function publish(j: Job) {
    if (redis.status !== "ready") return;
    try {
      await eager(() => cache.put(j));
    } catch {
      logger.warn({ jobId: j.id }, "Projection deferred to outbox");
    }
  }
  async function enqueue(tenantId: string, key: string, input: Submission) {
    const canonicalHash = fingerprint(input);
    const result = await db.$transaction(async (tx) => {
      // Serialize equal request keys across API replicas before looking up the winner.
      await tx.$queryRaw`SELECT 1 FROM pg_advisory_xact_lock(hashtextextended(${tenantId + ":enqueue:" + key},0))`;
      const repo = repositories(tx, tenantId);
      const prior = await repo.request("enqueue", key);
      if (prior) {
        if (prior.canonicalHash !== canonicalHash) throw conflict();
        return { response: prior.response };
      }
      const queue = await repo.queue(input.queue);
      if (!queue) throw new NotFoundError();
      await lockCapacity(tx, queue.id);
      await requireCapacity(tx, tenantId, queue.id, capacity);
      const now = await clock(tx);
      const dueAt = input.runAt ? new Date(input.runAt) : now;
      const id = randomUUID();
      const job = await record(
        tx,
        await tx.job.create({
          data: {
            id,
            tenantId,
            queueId: queue.id,
            rootId: id,
            handler: input.type,
            payload: input.payload,
            policy: {
              timeoutMs: input.timeoutMs,
              ...(input.retry ? { retry: input.retry } : {}),
            },
            priority: input.priority,
            maxAttempts: input.maxAttempts,
            dueAt,
            state: dueAt > now ? "scheduled" : "queued",
          },
        }),
      );
      const response = summary(job);
      await tx.idempotencyRecord.create({
        data: {
          tenantId,
          operation: "enqueue",
          key,
          canonicalHash,
          jobId: id,
          response,
        },
      });
      return { job, response };
    });
    if (result.job) await publish(result.job);
    return result.response;
  }
  async function cancel(
    tenant: string,
    id: string,
    version: bigint,
    reason: string,
  ) {
    const j = await db.$transaction(async (tx) => {
      const job = await lockJob(tx, tenant, id);
      if (job.version !== version) throw conflict();
      return move(
        tx,
        job,
        "cancelled",
        { finishedAt: await clock(tx) },
        { reason },
      );
    });
    await publish(j);
    return summary(j);
  }
  async function claim(
    tenantId: string,
    queueId: string,
    workerId: string,
    managed = false,
  ) {
    if (redis.status !== "ready") throw new NotReadyError();
    const queue = await db.queue.findFirst({
      where: { id: queueId, tenantId },
    });
    if (!queue) throw new NotFoundError();
    if (queue.paused) return null;
    const token = randomUUID();
    const entry = await cache.reserve(tenantId, queueId, token).catch(() => {
      throw new NotReadyError();
    });
    if (!entry) return null;
    const [id, v] = entry;
    const j = await db.$transaction(async (tx) => {
      const [current] = await tx.$queryRaw<
        { paused: boolean }[]
      >`SELECT paused FROM "Queue" WHERE id=${queueId}::uuid AND "tenantId"=${tenantId}::uuid FOR SHARE`;
      if (!current || current.paused) return null;
      const job = await lockJob(tx, tenantId, id);
      const now = await clock(tx);
      if (
        job.queueId !== queueId ||
        job.version !== BigInt(v) ||
        job.state !== "queued" ||
        job.dueAt > now ||
        job.attemptCount >= job.maxAttempts
      )
        return null;
      const deadline = new Date(now.getTime() + summary(job).timeoutMs);
      if (managed) {
        const live = await tx.worker.findFirst({
          where: {
            tenantId,
            id: workerId,
            stoppedAt: null,
            lastSeenAt: { gt: new Date(now.getTime() - leaseMs) },
            tenant: { enabled: true },
          },
        });
        if (!live) throw conflict();
      } else
        await tx.worker.upsert({
          where: { tenantId_id: { tenantId, id: workerId } },
          create: { tenantId, id: workerId, name: workerId },
          update: { lastSeenAt: now, stoppedAt: null },
        });
      await tx.jobAttempt.create({
        data: {
          id: token,
          tenantId,
          jobId: id,
          number: job.attemptCount + 1,
          createdAt: now,
          workerId,
          deadline,
          outcome: "running",
        },
      });
      return move(tx, job, "running", {
        attemptCount: { increment: 1 },
        activeToken: token,
        leaseUntil: managed
          ? new Date(Math.min(deadline.getTime(), now.getTime() + leaseMs))
          : deadline,
        errorCode: null,
      });
    });
    if (!j) {
      await cache
        .release(tenantId, queueId, id, token)
        .catch(() => logger.warn({ jobId: id }, "Reservation will expire"));
      const latest = await repositories(db, tenantId).job(id);
      if (latest) await publish(latest);
      return null;
    }
    // The committed attempt is authoritative even if Redis disappears after reservation.
    if (!j.leaseUntil || j.leaseUntil <= (await clock(db)))
      throw new NotReadyError();
    return { ...summary(j), token, payload: j.payload };
  }

  async function renew(
    tenantId: string,
    workerId: string,
    id: string,
    token: string,
  ) {
    return db.$transaction(async (tx) => {
      const job = await lockJob(tx, tenantId, id);
      const attempt = await tx.jobAttempt.findFirst({
        where: {
          tenantId,
          workerId,
          jobId: id,
          id: token,
          outcome: "running",
          worker: { stoppedAt: null },
          tenant: { enabled: true },
        },
        include: { worker: { select: { lastSeenAt: true } } },
      });
      const now = (await clock(tx)).getTime();
      if (
        !attempt ||
        attempt.worker.lastSeenAt.getTime() + leaseMs <= now ||
        job.activeToken !== token ||
        !job.leaseUntil ||
        job.leaseUntil.getTime() <= now ||
        attempt.deadline.getTime() <= now
      )
        throw conflict();
      const remaining = Math.min(leaseMs, attempt.deadline.getTime() - now);
      await tx.job.update({
        where: { id, activeToken: token },
        data: { leaseUntil: new Date(now + remaining) },
      });
      return remaining;
    });
  }
  async function acknowledge(
    tenant: string,
    id: string,
    workerId: string,
    token: string,
    details: Prisma.InputJsonObject = {},
  ) {
    const j = await db.$transaction(async (tx) => {
      const job = await lockJob(tx, tenant, id);
      const attempt = await tx.jobAttempt.findFirst({
        where: { tenantId: tenant, id: token, jobId: id, workerId },
      });
      if (!attempt) throw conflict();
      if (job.state === "succeeded" && attempt.outcome === "succeeded")
        return job;
      const now = await clock(tx);
      if (job.activeToken !== token || !job.leaseUntil || job.leaseUntil <= now)
        throw conflict();
      await tx.jobAttempt.update({
        where: { id: token },
        data: { endedAt: now, outcome: "succeeded" },
      });
      return move(
        tx,
        job,
        "succeeded",
        { finishedAt: now, activeToken: null, leaseUntil: null },
        details,
      );
    });
    await publish(j);
    return summary(j);
  }

  async function finishFailure(
    tx: Tx,
    j: Job,
    now: Date,
    error: Failure,
    expired = false,
  ) {
    const { token, errorCode } = error;
    const delay = retryDelay(
      summary(j).retry,
      j.attemptCount,
      j.maxAttempts,
      error,
    );
    const dueAt = delay === null ? null : new Date(now.getTime() + delay);
    await tx.jobAttempt.update({
      where: { id: token },
      data: {
        endedAt: now,
        outcome: expired ? "expired" : "failed",
        errorCode,
      },
    });
    if (!dueAt)
      await tx.deadLetterRecord.create({
        data: {
          tenantId: j.tenantId,
          jobId: j.id,
          reason: errorCode,
          createdAt: now,
          detail: {
            attempts: j.attemptCount,
            payload: redact(j.payload),
            ...diagnostic(error),
          },
        },
      });
    return move(
      tx,
      j,
      dueAt ? "retry_wait" : "dead",
      {
        activeToken: null,
        leaseUntil: null,
        errorCode,
        finishedAt: dueAt ? null : now,
        dueAt: dueAt ?? j.dueAt,
      },
      {
        attempt: j.attemptCount,
        errorCode,
        delayMs: delay,
        retryAt: dueAt?.toISOString() ?? null,
      },
    );
  }
  async function fail(
    tenantId: string,
    id: string,
    workerId: string,
    error: Failure,
  ) {
    const j = await db.$transaction(async (tx) => {
      const job = await lockJob(tx, tenantId, id);
      const attempt = await tx.jobAttempt.findFirst({
        where: { tenantId, jobId: id, id: error.token, workerId },
      });
      if (!attempt) throw conflict();
      if (attempt.outcome === "failed" && attempt.errorCode === error.errorCode)
        return job;
      const now = await clock(tx);
      if (
        job.activeToken !== error.token ||
        !job.leaseUntil ||
        job.leaseUntil <= now
      )
        throw conflict();
      return finishFailure(tx, job, now, error);
    });
    await publish(j);
    return summary(j);
  }
  const dlq = deadLetters(
    db,
    clock,
    retentionDays,
    lockJob,
    record,
    publish,
    capacity,
  );
  async function advance(tenantId: string, id: string) {
    return db.$transaction(async (tx) => {
      const locked = await tx.$queryRaw<
        { id: string }[]
      >`SELECT id FROM "Job" WHERE id=${id}::uuid AND "tenantId"=${tenantId}::uuid FOR UPDATE SKIP LOCKED`;
      if (!locked.length) return;
      const j = await tx.job.findUniqueOrThrow({ where: { id } });
      const now = await clock(tx);
      if (
        (j.state === "scheduled" || j.state === "retry_wait") &&
        j.dueAt <= now
      )
        return move(tx, j, "queued", {});
      if (
        j.state === "running" &&
        j.leaseUntil &&
        j.leaseUntil <= now &&
        j.activeToken
      ) {
        return finishFailure(
          tx,
          j,
          now,
          { token: j.activeToken, errorCode: "TIMEOUT" },
          true,
        );
      }
      return j;
    });
  }
  let cursor = "";
  async function advanceDue() {
    const now = await clock(db);
    await db.worker.updateMany({
      where: {
        name: { startsWith: "runtime:" },
        stoppedAt: null,
        lastSeenAt: { lte: new Date(now.getTime() - leaseMs) },
      },
      data: { stoppedAt: now },
    });
    // Independent quotas keep a scheduled backlog from starving expired leases.
    const select = { tenantId: true, id: true };
    const expired = await db.job.findMany({
      where: { state: "running", leaseUntil: { lte: now } },
      select,
      take: 50,
      orderBy: [{ leaseUntil: "asc" }, { id: "asc" }],
    });
    const due = await db.job.findMany({
      where: {
        state: { in: ["scheduled", "retry_wait"] },
        dueAt: { lte: now },
      },
      select,
      take: 50,
      orderBy: [{ dueAt: "asc" }, { id: "asc" }],
    });
    for (const row of [...expired, ...due]) {
      try {
        await advance(row.tenantId, row.id);
      } catch (error) {
        // A malformed record must not block unrelated expirations.
        if (
          error instanceof Error &&
          "code" in error &&
          ["P1001", "P1002", "P1008", "P1017", "P2024", "P2028"].includes(
            String(error.code),
          )
        )
          throw error;
        logger.error(
          {
            jobId: row.id,
            errorType: error instanceof Error ? error.name : "unknown",
          },
          "Transition deferred to next scan",
        );
      }
    }
  }
  async function reconcile() {
    if (redis.status !== "ready") return;
    const now = await databaseClock(db);
    const token = randomUUID();
    const rows = await db.$queryRaw<
      { id: string; jobId: string; failures: number }[]
    >`
 WITH batch AS (SELECT id FROM "OutboxEvent" WHERE "publishedAt" IS NULL AND "nextTryAt"<=now() AND ("dispatchUntil" IS NULL OR "dispatchUntil"<=now()) ORDER BY "nextTryAt",id LIMIT 50 FOR UPDATE SKIP LOCKED)
 UPDATE "OutboxEvent" o SET "dispatchToken"=${token}::uuid,"dispatchUntil"=now()+interval '30 seconds'
 FROM batch b,"JobEvent" e WHERE o.id=b.id AND o."eventId"=e.id RETURNING o.id,e."jobId",o.failures`;
    let interrupted = false;
    for (const row of rows) {
      if (redis.status !== "ready") {
        interrupted = true;
        break;
      }
      const job = await db.job.findUniqueOrThrow({ where: { id: row.jobId } });
      const where = { id: row.id, dispatchToken: token };
      const release = { dispatchUntil: null, dispatchToken: null };
      try {
        await cache.put(job);
      } catch {
        await db.outboxEvent.updateMany({
          where,
          data: {
            ...release,
            failures: { increment: 1 },
            nextTryAt: new Date(
              (await databaseClock(db)).getTime() +
                Math.ceil(
                  Math.min(60000, 1000 * 2 ** Math.min(6, row.failures)) *
                    (0.8 + 0.2 * Math.random()),
                ),
            ),
          },
        });
        logger.warn({ jobId: job.id }, "Outbox projection failed");
        interrupted = true;
        // Do not serially wait for 49 more Redis timeouts. Release unprocessed leases.
        break;
      }
      await db.outboxEvent.updateMany({
        where,
        data: { ...release, publishedAt: now },
      });
    }
    if (interrupted) {
      await db.outboxEvent.updateMany({
        where: {
          id: { in: rows.map((row) => row.id) },
          dispatchToken: token,
          publishedAt: null,
        },
        data: { dispatchUntil: null, dispatchToken: null },
      });
      return;
    }
    const batch = await db.job.findMany({
      where: {
        state: { in: ["scheduled", "queued", "retry_wait", "running"] },
        ...(cursor ? { id: { gt: cursor } } : {}),
      },
      orderBy: { id: "asc" },
      take: 50,
    });
    for (const job of batch) {
      if (redis.status !== "ready") return;
      try {
        await cache.put(job);
      } catch {
        logger.warn({ jobId: job.id }, "Reconciliation interrupted");
        cursor = job.id;
        return;
      }
      cursor = job.id;
    }
    if (batch.length < 50) cursor = "";
  }
  async function tick() {
    await advanceDue();
    await reconcile();
  }
  return {
    advanceDue,
    reconcile,
    db,
    enqueue,
    cancel,
    claim,
    renew,
    acknowledge,
    fail,
    dlq,
    tick,
  };
}
export type Engine = ReturnType<typeof engine>;
