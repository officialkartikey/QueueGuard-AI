import { lockCapacity, requireCapacity } from "./admission.ts";
import type {
  Prisma,
  PrismaClient,
  Job,
  DeadLetterRecord,
} from "@prisma/client";
import { z } from "zod";
import { conflict, summary } from "../domain/queue.ts";
import {
  redact,
  diagnostic,
  type listQuery,
  type groupQuery,
} from "../domain/dead-letter.ts";
import { failure } from "../domain/retry.ts";
import { NotFoundError, AppError } from "../adapters/http/errors.ts";
import { repositories } from "../adapters/postgres/repositories.ts";

type Tx = Prisma.TransactionClient;
export type Actor = { userId: string; requestId: string };
type Query = z.infer<typeof listQuery> | z.infer<typeof groupQuery>;
type Target = { id: string; version: string };
const safeFrames = z
  .array(z.string().regex(/^at \[redacted\]:\d{1,7}:\d{1,5}$/))
  .max(8);
const snapshot = z.object({ stack: safeFrames, message: z.string() });
export function deadLetters(
  db: PrismaClient,
  clock: (tx: Tx) => Promise<Date>,
  days: number,
  lockJob: (tx: Tx, tenant: string, id: string) => Promise<Job>,
  record: (tx: Tx, j: Job, details: Prisma.InputJsonObject) => Promise<Job>,
  publish: (job: Job) => Promise<void>,
  capacity: number,
) {
  const horizon = days * 86400000;
  function view(row: DeadLetterRecord, now: Date) {
    const archiveAt = new Date(row.createdAt.getTime() + horizon);
    const {
      id,
      jobId,
      reason,
      createdAt,
      queueName,
      status,
      fingerprint,
      revision,
    } = row;
    return {
      id,
      jobId,
      reason,
      createdAt,
      queueName,
      status,
      fingerprint,
      version: String(revision),
      archiveAt,
      archived: archiveAt <= now,
    };
  }
  function where(
    tenantId: string,
    q: Query,
    now: Date,
  ): Prisma.DeadLetterRecordWhereInput {
    if (q.from && q.to && Date.parse(q.from) >= Date.parse(q.to))
      throw new AppError(400, "INVALID_INPUT", "Invalid date range");
    const cutoff = new Date(now.getTime() - horizon);
    return {
      tenantId,
      ...(q.status ? { status: q.status } : {}),
      ...(q.errorCode ? { reason: q.errorCode } : {}),
      ...(q.queue ? { queueName: q.queue } : {}),
      ...(q.jobId ? { jobId: q.jobId } : {}),
      ...(q.fingerprint ? { fingerprint: q.fingerprint } : {}),
      createdAt: {
        ...(q.from ? { gte: q.from } : {}),
        ...(q.to ? { lt: q.to } : {}),
        ...(q.scope === "active"
          ? { gt: cutoff }
          : q.scope === "archived"
            ? { lte: cutoff }
            : {}),
      },
    };
  }
  async function list(tenantId: string, q: z.infer<typeof listQuery>) {
    const now = await clock(db);
    const filter = where(tenantId, q, now);
    if (
      q.cursor &&
      !(await db.deadLetterRecord.findFirst({
        where: { ...filter, id: q.cursor },
        select: { id: true },
      }))
    )
      throw new NotFoundError();
    const rows = await db.deadLetterRecord.findMany({
      where: filter,
      orderBy: [{ createdAt: "desc" }, { id: "desc" }],
      take: q.limit + 1,
      ...(q.cursor ? { cursor: { id: q.cursor }, skip: 1 } : {}),
    });
    const items = rows.slice(0, q.limit).map((row) => view(row, now));
    return {
      items,
      nextCursor: rows.length > q.limit ? items.at(-1)?.id : null,
    };
  }
  async function groups(tenantId: string, q: z.infer<typeof groupQuery>) {
    const rows = await db.deadLetterRecord.groupBy({
      by: ["fingerprint"],
      where: {
        ...where(tenantId, q, await clock(db)),
        ...(q.cursor ? { AND: [{ fingerprint: { gt: q.cursor } }] } : {}),
      },
      orderBy: { fingerprint: "asc" },
      _count: true,
      _max: { createdAt: true },
      take: q.limit + 1,
    });
    const items = rows.slice(0, q.limit).map((r) => ({
      fingerprint: r.fingerprint,
      count: r._count,
      lastFailure: r._max?.createdAt,
    }));
    return {
      items,
      nextCursor: rows.length > q.limit ? items.at(-1)?.fingerprint : null,
    };
  }
  async function detail(tenantId: string, id: string) {
    return db.$transaction(
      async (tx) => {
        const row = await tx.deadLetterRecord.findFirst({
          where: { tenantId, id },
          include: {
            job: {
              include: {
                replay: { select: { id: true, state: true } },
                attempts: {
                  orderBy: { number: "asc" },
                  select: {
                    number: true,
                    workerId: true,
                    worker: { select: { name: true } },
                    createdAt: true,
                    deadline: true,
                    endedAt: true,
                    outcome: true,
                    errorCode: true,
                  },
                },
              },
            },
          },
        });
        if (!row) throw new NotFoundError();
        const { job, ...entry } = row;
        const audit = await tx.auditLog.findMany({
          where: { tenantId, targetId: id, action: { startsWith: "dlq." } },
          orderBy: [{ createdAt: "asc" }, { id: "asc" }],
          select: {
            action: true,
            userId: true,
            reason: true,
            createdAt: true,
            requestId: true,
          },
        });
        const saved = snapshot.safeParse(entry.detail);
        const fallback = diagnostic({
          errorCode: failure.shape.errorCode.parse(entry.reason),
        });
        return {
          ...view(entry, await clock(tx)),
          job: summary(job),
          payload: redact(job.payload),
          error: {
            type: entry.reason,
            message: fallback.message,
            stack: saved.success ? saved.data.stack : [],
          },
          attempts: job.attempts,
          replay: job.replay,
          audit,
        };
      },
      { isolationLevel: "RepeatableRead" },
    );
  }
  async function change(
    tx: Tx,
    tenantId: string,
    target: Target,
    action: "quarantine" | "release" | "replay",
    actor: Actor,
    reason: string,
    legacy = false,
    approved?: "RETRY_JOB" | "QUARANTINE_JOB" | "INCREASE_BACKOFF",
  ) {
    const lookup = legacy ? { jobId: target.id } : { id: target.id };
    const ref = await tx.deadLetterRecord.findFirst({
      where: { tenantId, ...lookup },
      select: { jobId: true, job: { select: { queueId: true } } },
    });
    if (!ref) {
      if (legacy) {
        await lockJob(tx, tenantId, target.id);
        throw conflict();
      }
      throw new NotFoundError();
    }
    if (action === "replay") await lockCapacity(tx, ref.job.queueId);
    const parent = await lockJob(tx, tenantId, ref.jobId);
    const row = await tx.deadLetterRecord.findUniqueOrThrow({
      where: { tenantId_jobId: { tenantId, jobId: parent.id } },
    });
    const now = await clock(tx);
    if (
      parent.state !== "dead" ||
      (legacy && parent.version !== BigInt(target.version))
    )
      throw conflict();
    if (
      approved &&
      (row.status !== "pending" ||
        String(row.revision) !== target.version ||
        view(row, now).archived)
    )
      throw conflict();
    const existing = await tx.job.findFirst({
      where: { tenantId, parentId: parent.id },
    });
    if (existing) {
      if (approved) throw conflict();
      if (
        action === "replay" &&
        (legacy ||
          BigInt(target.version) === BigInt(row.revision - 1) ||
          String(row.revision) === target.version)
      )
        return existing;
      throw conflict();
    }
    if (
      (!legacy && String(row.revision) !== target.version) ||
      row.status !== (action === "release" ? "quarantined" : "pending")
    )
      throw conflict();
    if (
      action === "replay" &&
      (view(row, now).archived ||
        (await tx.effect.findFirst({
          where: {
            tenantId,
            rootId: parent.rootId,
            state: { in: ["pending", "unknown"] },
          },
        })))
    )
      throw conflict();
    if (action === "replay")
      await requireCapacity(tx, tenantId, parent.queueId, capacity);
    const updated = await tx.deadLetterRecord.update({
      where: { id: row.id, revision: row.revision },
      data: {
        revision: { increment: 1 },
        status:
          action === "replay"
            ? "replayed"
            : action === "release"
              ? "pending"
              : "quarantined",
      },
    });
    await repositories(tx, tenantId).audit({
      ...actor,
      action: "dlq." + action,
      targetId: row.id,
      reason,
    });
    if (action !== "replay") return view(updated, now);
    const {
      rootId,
      queueId,
      handler,
      handlerVersion,
      payload,
      policy,
      priority,
      maxAttempts,
    } = parent;
    let childPolicy = policy as Prisma.InputJsonObject;
    let delayMs = 0;
    if (approved === "INCREASE_BACKOFF") {
      const { retry } = summary(parent);
      const baseDelayMs = Math.min(
        86400000,
        2 * Math.min(retry.baseDelayMs, retry.maxDelayMs),
      );
      delayMs = baseDelayMs;
      if (baseDelayMs <= Math.min(retry.baseDelayMs, retry.maxDelayMs))
        throw conflict();
      childPolicy = {
        ...childPolicy,
        retry: {
          ...retry,
          strategy: "exponential",
          baseDelayMs,
          maxDelayMs: Math.max(retry.maxDelayMs, baseDelayMs),
        },
      };
    }
    const child = await tx.job.create({
      data: {
        tenantId,
        parentId: parent.id,
        rootId,
        queueId,
        handler,
        handlerVersion,
        payload: payload as Prisma.InputJsonObject,
        policy: childPolicy,
        priority,
        maxAttempts,
        state: delayMs ? "scheduled" : "queued",
        dueAt: new Date(now.getTime() + delayMs),
      },
    });
    return record(tx, child, {
      parentId: parent.id,
      deadLetterId: row.id,
      operator: actor.userId,
    });
  }
  async function replay(
    tenant: string,
    targets: Target[],
    actor: Actor,
    reason: string,
    legacy = false,
  ) {
    const jobs = await db.$transaction(
      async (tx) => {
        if (targets.length > 1) {
          const rows = await tx.deadLetterRecord.findMany({
            where: { tenantId: tenant, id: { in: targets.map((t) => t.id) } },
            select: { job: { select: { queueId: true } } },
          });
          for (const q of [...new Set(rows.map((r) => r.job.queueId))].sort())
            await lockCapacity(tx, q);
        }
        const result = new Map<string, Job>();
        for (const target of [...targets].sort((a, b) =>
          a.id.localeCompare(b.id),
        )) {
          const child = await change(
            tx,
            tenant,
            target,
            "replay",
            actor,
            reason,
            legacy,
          );
          if (!("state" in child)) throw conflict();
          result.set(target.id, child);
        }
        return targets.map((t) => result.get(t.id)!);
      },
      { timeout: 20000 },
    );
    for (const job of jobs) await publish(job);
    return jobs.map(summary);
  }
  async function quarantine(
    tenant: string,
    target: Target,
    actor: Actor,
    reason: string,
    action: "quarantine" | "release",
  ) {
    const result = await db.$transaction((tx) =>
      change(tx, tenant, target, action, actor, reason),
    );
    if ("state" in result) throw conflict();
    return result;
  }
  async function applyApproved(
    tx: Tx,
    tenantId: string,
    target: Target,
    actor: Actor,
    reason: string,
    approved: "RETRY_JOB" | "INCREASE_BACKOFF" | "QUARANTINE_JOB",
  ) {
    const result = await change(
      tx,
      tenantId,
      target,
      approved === "QUARANTINE_JOB" ? "quarantine" : "replay",
      actor,
      reason,
      false,
      approved,
    );
    return "state" in result
      ? {
          outcome:
            result.state === "scheduled"
              ? ("scheduled" as const)
              : ("queued" as const),
          childId: result.id,
        }
      : { outcome: "quarantined" as const };
  }
  return { list, groups, detail, replay, quarantine, applyApproved };
}
