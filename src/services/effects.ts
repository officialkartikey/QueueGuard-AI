import type { PrismaClient } from "@prisma/client";
import { z } from "zod";
import { conflict } from "../domain/queue.ts";

const statusCode = z.coerce.number().int().min(200).max(299);
type Delivery = { tenantId: string; rootId: string; id: string; token: string };
// The receipt survives failure between confirmed delivery and acknowledgment.
// A lost reply before this commit still requires receiver-side deduplication.
export async function deliverWithReceipt(
  db: PrismaClient,
  job: Delivery,
  send: () => Promise<Record<string, string | number>>,
) {
  const { tenantId, rootId, id, token } = job;
  const key = { tenantId, rootId, step: "webhook.deliver" };
  const where = { tenantId_rootId_step: key };
  // Check ownership before I/O and again before committing a receipt.
  const live = await db.$queryRaw<
    { id: string }[]
  >`SELECT id FROM "Job" WHERE id=${id}::uuid AND "tenantId"=${tenantId}::uuid AND "rootId"=${rootId}::uuid AND handler='webhook.deliver' AND "activeToken"=${token}::uuid AND "leaseUntil">clock_timestamp()`;
  if (!live.length) throw conflict();
  const prior = await db.effect.findUnique({ where });
  if (prior) {
    if (prior.state !== "done") throw conflict();
    return { status: statusCode.parse(prior.providerRef) };
  }
  const result = await send();
  const status = statusCode.parse(result.status);
  await db.$transaction(async (tx) => {
    const live = await tx.$queryRaw<
      { id: string }[]
    >`SELECT id FROM "Job" WHERE id=${id}::uuid AND "tenantId"=${tenantId}::uuid AND "rootId"=${rootId}::uuid AND "activeToken"=${token}::uuid AND "leaseUntil">clock_timestamp() FOR UPDATE`;
    if (!live.length) throw conflict();
    await tx.effect.create({
      data: { ...key, state: "done", providerRef: String(status) },
    });
  });
  return { status };
}
