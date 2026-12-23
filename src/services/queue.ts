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

type Tx = Prisma.TransactionClient;
async function clock(tx: Tx) {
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
export function engine(db: PrismaClient, redis: Redis, logger: Logger) {
  const cache = projection(redis);
  async function publish(j: Job) {
    try {
      await cache.put(j);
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
            policy: { timeoutMs: input.timeoutMs },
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
  async function claim(tenantId: string, queueId: string, workerId: string) {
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
      await tx.worker.upsert({
        where: { tenantId_id: { tenantId, id: workerId } },
        create: { tenantId, id: workerId, name: workerId },
        update: { lastSeenAt: now },
      });
      await tx.jobAttempt.create({
        data: {
          id: token,
          tenantId,
          jobId: id,
          number: job.attemptCount + 1,
          workerId,
          deadline,
          outcome: "running",
        },
      });
      return move(tx, job, "running", {
        attemptCount: { increment: 1 },
        activeToken: token,
        leaseUntil: deadline,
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
    if (!(await cache.owns(j, token).catch(() => false)))
      throw new NotReadyError();
    if (!j.leaseUntil || j.leaseUntil <= (await clock(db)))
      throw new NotReadyError();
    return { ...summary(j), token, payload: j.payload };
  }
  async function acknowledge(
    tenant: string,
    id: string,
    workerId: string,
    token: string,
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
      return move(tx, job, "succeeded", {
        finishedAt: now,
        activeToken: null,
        leaseUntil: null,
      });
    });
    await publish(j);
    return summary(j);
  }
  async function advance(tenantId: string, id: string) {
    return db.$transaction(async (tx) => {
      const j = await lockJob(tx, tenantId, id);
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
        await tx.jobAttempt.update({
          where: { id: j.activeToken },
          data: { endedAt: now, outcome: "expired", errorCode: "TIMEOUT" },
        });
        const dead = j.attemptCount >= j.maxAttempts;
        if (dead)
          await tx.deadLetterRecord.create({
            data: {
              tenantId,
              jobId: id,
              reason: "TIMEOUT",
              detail: { attempts: j.attemptCount },
            },
          });
        return move(tx, j, dead ? "dead" : "retry_wait", {
          activeToken: null,
          leaseUntil: null,
          errorCode: "TIMEOUT",
          finishedAt: dead ? now : null,
          dueAt: new Date(now.getTime() + 1000),
        });
      }
      return j;
    });
  }
  let cursor = "";
  async function tick() {
    const now = await clock(db);
    const due = await db.job.findMany({
      where: {
        OR: [
          { state: { in: ["scheduled", "retry_wait"] }, dueAt: { lte: now } },
          { state: "running", leaseUntil: { lte: now } },
        ],
      },
      select: { tenantId: true, id: true },
      take: 50,
      orderBy: { dueAt: "asc" },
    });
    for (const row of due) await publish(await advance(row.tenantId, row.id));
    if (redis.status !== "ready") return;
    const token = randomUUID();
    const rows = await db.$queryRaw<{ id: string; jobId: string }[]>`
 WITH batch AS (SELECT id FROM "OutboxEvent" WHERE "publishedAt" IS NULL AND "nextTryAt"<=now() AND ("dispatchUntil" IS NULL OR "dispatchUntil"<=now()) ORDER BY "nextTryAt",id LIMIT 50 FOR UPDATE SKIP LOCKED)
 UPDATE "OutboxEvent" o SET "dispatchToken"=${token}::uuid,"dispatchUntil"=now()+interval '30 seconds'
 FROM batch b,"JobEvent" e WHERE o.id=b.id AND o."eventId"=e.id RETURNING o.id,e."jobId"`;
    for (const row of rows) {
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
            nextTryAt: new Date(now.getTime() + 5000),
          },
        });
        logger.warn({ jobId: job.id }, "Outbox projection failed");
        continue;
      }
      await db.outboxEvent.updateMany({
        where,
        data: { ...release, publishedAt: now },
      });
    }
    const batch = await db.job.findMany({
      where: {
        state: { in: ["scheduled", "queued", "retry_wait", "running"] },
        ...(cursor ? { id: { gt: cursor } } : {}),
      },
      orderBy: { id: "asc" },
      take: 50,
    });
    for (const job of batch) await publish(job);
    cursor = batch.length === 50 ? batch[49]!.id : "";
  }
  return { db, enqueue, cancel, claim, acknowledge, tick };
}
export type Engine = ReturnType<typeof engine>;
