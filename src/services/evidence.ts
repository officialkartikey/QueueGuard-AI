import { JobState, type PrismaClient } from "@prisma/client";
import { z } from "zod";
import { NotFoundError } from "../adapters/http/errors.ts";
import { diagnostic } from "../domain/dead-letter.ts";
import type { Evidence } from "../domain/analysis.ts";
import { failure, retryPolicy } from "../domain/retry.ts";
import { timeout } from "../domain/queue.ts";

// Explicit projections exclude payload, event data, user text, handler names and credentials.
export async function evidence(db: PrismaClient, tenantId: string, id: string) {
  const row = await db.deadLetterRecord.findFirst({
    where: { tenantId, id },
    select: {
      fingerprint: true,
      revision: true,
      reason: true,
      createdAt: true,
      job: {
        select: {
          queueId: true,
          maxAttempts: true,
          policy: true,
          attempts: {
            orderBy: { number: "asc" },
            take: 20,
            select: {
              number: true,
              outcome: true,
              errorCode: true,
              createdAt: true,
              endedAt: true,
              worker: { select: { lastSeenAt: true, stoppedAt: true } },
            },
          },
          events: {
            orderBy: { version: "desc" },
            take: 40,
            select: { kind: true, createdAt: true },
          },
        },
      },
    },
  });
  if (!row) throw new NotFoundError();
  const { job, fingerprint } = row;
  const category = failure.shape.errorCode.parse(row.reason);
  const { timeoutMs, retry } = z
    .object({ timeoutMs: timeout, retry: retryPolicy.prefault({}) })
    .parse(job.policy);
  const prior = {
    tenantId,
    fingerprint,
    id: { not: id },
    createdAt: { lte: row.createdAt },
  };
  const [groups, total, recovered, lastDay] = await Promise.all([
    db.job.groupBy({
      by: ["state"],
      where: { tenantId, queueId: job.queueId },
      _count: true,
    }),
    db.deadLetterRecord.count({ where: prior }),
    db.deadLetterRecord.count({ where: { ...prior, status: "recovered" } }),
    db.deadLetterRecord.count({
      where: {
        ...prior,
        createdAt: {
          lte: row.createdAt,
          gte: new Date(row.createdAt.getTime() - 86400000),
        },
      },
    }),
  ]);
  const data: Evidence = {
    category,
    message: diagnostic({ errorCode: category }).message,
    attempts: job.attempts.map((a) => ({
      number: a.number,
      outcome: a.outcome,
      code: failure.shape.errorCode.nullable().parse(a.errorCode),
      elapsedMs: Math.max(
        0,
        (a.endedAt ?? row.createdAt).getTime() - a.createdAt.getTime(),
      ),
      worker: a.worker.stoppedAt
        ? "stopped"
        : Date.now() - a.worker.lastSeenAt.getTime() < 6000
          ? "recent"
          : "stale",
    })),
    events: job.events.reverse().flatMap((e) => {
      const state = z.enum(JobState).safeParse(e.kind);
      return state.success
        ? [
            {
              state: state.data,
              offsetMs: e.createdAt.getTime() - row.createdAt.getTime(),
            },
          ]
        : [];
    }),
    queue: Object.fromEntries(groups.map((g) => [g.state, g._count])),
    similar: { total, recovered, lastDay },
    retry: {
      baseDelayMs: retry.baseDelayMs,
      maxDelayMs: retry.maxDelayMs,
      strategy: retry.strategy,
      maxAttempts: job.maxAttempts,
      timeoutMs,
    },
  };
  return { data, fingerprint, revision: row.revision };
}
