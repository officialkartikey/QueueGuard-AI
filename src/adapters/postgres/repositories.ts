import { Prisma, type PrismaClient } from "@prisma/client";
import { z } from "zod";

export function repositories(db: Prisma.TransactionClient, tenant: string) {
  const tenantId = z.uuid().parse(tenant);
  const byId = (id: string) => ({ tenantId_id: { tenantId, id } });
  return {
    user: (id: string) => db.user.findUnique({ where: byId(id) }),
    activeKey: (digest: string) =>
      db.apiKey.findFirst({
        where: {
          tenantId,
          digest,
          revokedAt: null,
          OR: [{ expiresAt: null }, { expiresAt: { gt: new Date() } }],
          user: { enabled: true },
          tenant: { enabled: true },
        },
      }),
    queue: (name: string) =>
      db.queue.findUnique({ where: { tenantId_name: { tenantId, name } } }),
    createQueue: (name: string) =>
      db.queue.create({
        data: { tenantId, name: z.string().trim().min(1).max(128).parse(name) },
      }),
    job: (id: string) => db.job.findUnique({ where: byId(id) }),
    attempts: (jobId: string) =>
      db.jobAttempt.findMany({
        where: { tenantId, jobId },
        orderBy: { number: "asc" },
      }),
    history: (jobId: string, after = 0n) =>
      db.jobEvent.findMany({
        where: { tenantId, jobId, version: { gt: after } },
        orderBy: { version: "asc" },
        take: 100,
      }),
    worker: (id: string) => db.worker.findUnique({ where: byId(id) }),
    deadLetter: (jobId: string) =>
      db.deadLetterRecord.findUnique({
        where: { tenantId_jobId: { tenantId, jobId } },
      }),
    recommendations: (deadLetterId: string) =>
      db.recoveryRecommendation.findMany({
        where: { tenantId, deadLetterId },
        orderBy: { createdAt: "desc" },
        take: 100,
      }),
    request: (operation: string, key: string) =>
      db.idempotencyRecord.findUnique({
        where: { tenantId_operation_key: { tenantId, operation, key } },
      }),
    audit: (
      entry: Pick<
        Prisma.AuditLogUncheckedCreateInput,
        "userId" | "action" | "targetId" | "requestId" | "reason"
      >,
    ) => db.auditLog.create({ data: { ...entry, tenantId } }),
    appendEvent: (
      jobId: string,
      version: bigint,
      kind: string,
      data: Prisma.InputJsonObject,
    ) =>
      db.jobEvent.create({
        data: { tenantId, jobId, version, kind, data, outbox: { create: {} } },
      }),
    pendingEvents: (now: Date) =>
      db.outboxEvent.findMany({
        where: {
          tenantId,
          publishedAt: null,
          nextTryAt: { lte: now },
          OR: [{ dispatchUntil: null }, { dispatchUntil: { lte: now } }],
        },
        include: { event: true },
        orderBy: [{ nextTryAt: "asc" }, { id: "asc" }],
        take: 100,
      }),
  };
}

// Only retry transactions PostgreSQL has aborted. Callbacks must have no external effects.
export async function transaction<T>(
  db: PrismaClient,
  work: (tx: Prisma.TransactionClient) => Promise<T>,
): Promise<T> {
  for (let attempt = 0; ; attempt++) {
    try {
      return await db.$transaction(work, {
        isolationLevel: "Serializable",
        maxWait: 2000,
        timeout: 5000,
      });
    } catch (error) {
      if (
        attempt >= 2 ||
        !(error instanceof Prisma.PrismaClientKnownRequestError) ||
        error.code !== "P2034"
      )
        throw error;
      await new Promise((resolve) =>
        setTimeout(resolve, Math.random() * 50 * 2 ** attempt),
      );
    }
  }
}
