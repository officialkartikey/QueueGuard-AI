import type { Prisma } from "@prisma/client";
import { AppError } from "../adapters/http/errors.ts";

// Held only by transactions adding active jobs. Releases and retries never need capacity.
export async function lockCapacity(
  tx: Prisma.TransactionClient,
  queueId: string,
) {
  await tx.$queryRaw`SELECT 1 FROM pg_advisory_xact_lock(hashtextextended(${"capacity:" + queueId},0))`;
}
export async function requireCapacity(
  tx: Prisma.TransactionClient,
  tenantId: string,
  queueId: string,
  limit: number,
) {
  const active = await tx.job.count({
    where: {
      tenantId,
      queueId,
      state: { in: ["queued", "running", "retry_wait", "scheduled"] },
    },
  });
  if (active >= limit)
    throw new AppError(429, "QUEUE_FULL", "Queue capacity reached");
}
