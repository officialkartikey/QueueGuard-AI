import { z } from "zod";
import type { RecoveryRecommendation } from "@prisma/client";
import {
  analyze,
  type AnalysisOptions,
} from "../adapters/analysis-provider.ts";
import { AppError, NotFoundError } from "../adapters/http/errors.ts";
import { repositories } from "../adapters/postgres/repositories.ts";
import { action, advice, explain, type Action } from "../domain/analysis.ts";
import { conflict } from "../domain/queue.ts";
import type { Actor } from "./dead-letters.ts";
import type { Engine } from "./queue.ts";
import { evidence } from "./evidence.ts";

const report = z.strictObject({
  advice,
  source: z.enum([
    "provider",
    "rules",
    "misconfigured",
    "invalid_output",
    "rate_limited",
    "timeout",
    "unavailable",
  ]),
  revision: z.int().positive(),
  fingerprint: z.string().regex(/^[a-f0-9]{64}$/),
  similar: z.strictObject({
    total: z.int(),
    recovered: z.int(),
    lastDay: z.int(),
  }),
  phase: z.enum([
    "pending",
    "approved",
    "rejected",
    "scheduled",
    "queued",
    "quarantined",
    "manual_pending",
    "completed",
    "failed",
    "blocked",
  ]),
  selected: action.nullable(),
  childId: z.uuid().nullable(),
});
type Report = z.infer<typeof report>;
type Operation =
  | { kind: "approve"; action: Action }
  | { kind: "reject" | "execute" }
  | { kind: "complete"; outcome: "completed" | "failed" };
function view(row: RecoveryRecommendation) {
  const value = report.parse(row.recommendation);
  return {
    id: row.id,
    createdAt: row.createdAt,
    updatedAt: row.updatedAt,
    deadLetterId: row.deadLetterId,
    model: row.model,
    promptVersion: row.promptVersion,
    ...value,
    explanation: explain(value.advice),
  };
}
export function analysisService(engine: Engine, options: AnalysisOptions) {
  const { db } = engine;
  async function request(tenantId: string, deadLetterId: string, actor: Actor) {
    const { data, fingerprint, revision } = await evidence(
      db,
      tenantId,
      deadLetterId,
    );
    // Never hold a transaction while waiting on a remote provider.
    const result = await analyze(data, options);
    const recommendation = report.parse({
      ...result,
      fingerprint,
      revision,
      similar: data.similar,
      phase: "pending",
      selected: null,
      childId: null,
    });
    return db.$transaction(async (tx) => {
      const row = await tx.recoveryRecommendation.create({
        data: {
          tenantId,
          deadLetterId,
          model: options.provider?.model ?? "rules",
          promptVersion: "v1",
          status: "ready",
          recommendation,
          tries: options.provider && result.source !== "rate_limited" ? 1 : 0,
        },
      });
      await repositories(tx, tenantId).audit({
        ...actor,
        targetId: row.id,
        action: "analysis.created",
        reason: result.source,
      });
      return view(row);
    });
  }
  async function history(
    tenantId: string,
    deadLetterId: string,
    limit: number,
    cursor?: string,
  ) {
    const where = { tenantId, deadLetterId, promptVersion: "v1" };
    if (
      !(await db.deadLetterRecord.findFirst({
        where: { tenantId, id: deadLetterId },
        select: { id: true },
      }))
    )
      throw new NotFoundError();
    if (
      cursor &&
      !(await db.recoveryRecommendation.findFirst({
        where: { ...where, id: cursor },
        select: { id: true },
      }))
    )
      throw new NotFoundError();
    const rows = await db.recoveryRecommendation.findMany({
      where,
      orderBy: [{ createdAt: "desc" }, { id: "desc" }],
      take: limit + 1,
      ...(cursor ? { cursor: { id: cursor }, skip: 1 } : {}),
    });
    const items = rows.slice(0, limit).map(view);
    const children = await db.job.findMany({
      where: {
        tenantId,
        id: { in: items.flatMap((i) => (i.childId ? [i.childId] : [])) },
      },
      select: { id: true, state: true, finishedAt: true, dueAt: true },
    });
    const audit = await db.auditLog.findMany({
      where: {
        tenantId,
        targetId: { in: items.map((i) => i.id) },
        action: { startsWith: "analysis." },
      },
      orderBy: { createdAt: "asc" },
      select: {
        targetId: true,
        action: true,
        reason: true,
        requestId: true,
        userId: true,
        createdAt: true,
      },
    });
    return {
      items: items.map((i) => ({
        ...i,
        child: children.find((c) => c.id === i.childId) ?? null,
        audit: audit.filter((a) => a.targetId === i.id),
      })),
      nextCursor: rows.length > limit ? items.at(-1)?.id : null,
    };
  }
  async function decide(
    tenantId: string,
    id: string,
    actor: Actor,
    reason: string,
    op: Operation,
  ) {
    const response = await db.$transaction(async (tx) => {
      await tx.$queryRaw`SELECT id FROM "RecoveryRecommendation" WHERE "tenantId"=${tenantId}::uuid AND id=${id}::uuid FOR UPDATE`;
      const row = await tx.recoveryRecommendation.findFirst({
        where: { tenantId, id, promptVersion: "v1" },
      });
      if (!row) throw new NotFoundError();
      const current = report.parse(row.recommendation);
      const next: Report = { ...current };
      if (op.kind === "approve" || op.kind === "reject") {
        if (current.phase !== "pending") throw conflict();
        if (op.kind === "approve") {
          if (!current.advice.actions.includes(op.action)) throw conflict();
          next.selected = op.action;
          next.phase = "approved";
        } else next.phase = "rejected";
      } else if (op.kind === "complete") {
        if (current.phase !== "manual_pending") throw conflict();
        next.phase = op.outcome;
      } else {
        if (current.phase !== "approved" || !current.selected) throw conflict();
        if (
          current.selected === "REQUEST_MANUAL_REVIEW" ||
          current.selected === "REDUCE_CONCURRENCY"
        ) {
          next.phase = "manual_pending";
        } else {
          await tx.$executeRaw`SAVEPOINT approved_recovery`;
          try {
            const result = await engine.dlq.applyApproved(
              tx,
              tenantId,
              { id: row.deadLetterId, version: String(current.revision) },
              actor,
              reason,
              current.selected,
            );
            next.phase = result.outcome;
            next.childId = result.childId ?? null;
          } catch (error) {
            await tx.$executeRaw`ROLLBACK TO SAVEPOINT approved_recovery`;
            next.phase =
              error instanceof AppError && [409, 429].includes(error.status)
                ? "blocked"
                : "failed";
          }
        }
      }
      const updated = await tx.recoveryRecommendation.update({
        where: { id },
        data: {
          recommendation: next,
          status: next.phase === "rejected" ? "rejected" : "ready",
        },
      });
      await repositories(tx, tenantId).audit({
        ...actor,
        targetId: id,
        action: "analysis." + next.phase,
        reason,
      });
      return view(updated);
    });
    if (response.phase === "blocked") throw conflict();
    if (op.kind === "execute" && response.phase === "failed")
      throw new AppError(500, "EXECUTION_FAILED", "Recovery execution failed");
    return response;
  }
  return { request, history, decide };
}
