import { failure } from "../../domain/retry.ts";
import { Router, type RequestHandler } from "express";
import { JobState } from "@prisma/client";
import { z } from "zod";
import { AppError, NotFoundError } from "./errors.ts";
import { digest, name, submission, summary } from "../../domain/queue.ts";
import type { Engine } from "../../services/queue.ts";

const page = {
  limit: z.coerce.number().int().min(1).max(100).default(25),
  cursor: z.uuid().optional(),
};
function paginate<T extends { id: string }>(rows: T[], limit: number) {
  const items = rows.slice(0, limit);
  return { items, nextCursor: rows.length > limit ? items.at(-1)?.id : null };
}
export function routes(engine: Engine) {
  const { db } = engine;
  const router = Router();
  const route =
    (
      role: string,
      handler: (
        tenant: string,
        worker: string,
        req: Parameters<RequestHandler>[0],
      ) => Promise<unknown>,
      status = 200,
    ): RequestHandler =>
    async (req, res) => {
      const token = req
        .get("Authorization")
        ?.match(/^Bearer ([A-Za-z0-9_-]{43})$/)?.[1];
      const key =
        token &&
        (await db.apiKey.findUnique({
          where: { digest: digest(token) },
          include: { user: true, tenant: true },
        }));
      if (
        !key ||
        !key.tenant.enabled ||
        !key.user.enabled ||
        key.revokedAt ||
        (key.expiresAt && key.expiresAt <= new Date())
      )
        throw new AppError(401, "UNAUTHORIZED", "Invalid credential");
      if (!key.user.roles.includes(role))
        throw new AppError(403, "FORBIDDEN", "Insufficient role");
      const data = await handler(key.tenantId, key.id, req);
      if (status === 202 && data && typeof data === "object" && "id" in data)
        res.location("/v1/jobs/" + data.id);
      res.status(status).json({
        success: true,
        data,
        requestId: res.getHeader("X-Request-ID"),
      });
    };
  const queue = async (tenantId: string, id: unknown) => {
    const row = await db.queue.findFirst({
      where: { tenantId, id: z.uuid().parse(id) },
    });
    if (!row) throw new NotFoundError();
    return row;
  };
  router.post(
    "/queues",
    route(
      "operator",
      async (tenantId, _, req) => {
        const body = z.strictObject({ name }).parse(req.body);
        return db.queue.create({ data: { tenantId, name: body.name } });
      },
      201,
    ),
  );
  router.get(
    "/queues",
    route("reader", async (tenantId, _, req) => {
      const { limit, cursor } = z.strictObject(page).parse(req.query);
      return paginate(
        await db.queue.findMany({
          where: { tenantId, ...(cursor ? { id: { gt: cursor } } : {}) },
          orderBy: { id: "asc" },
          take: limit + 1,
        }),
        limit,
      );
    }),
  );
  router.get(
    "/queues/:id",
    route("reader", (tenant, _, req) => queue(tenant, req.params.id)),
  );
  for (const action of ["pause", "resume"]) {
    router.post(
      "/queues/:id/" + action,
      route("operator", async (tenantId, _, req) => {
        const { id } = await queue(tenantId, req.params.id);
        return db.queue.update({
          where: { tenantId_id: { tenantId, id } },
          data: { paused: action === "pause" },
        });
      }),
    );
  }
  router.get(
    "/queues/:id/stats",
    route("reader", async (tenantId, _, req) => {
      const { id: queueId } = await queue(tenantId, req.params.id);
      const counts = await db.job.groupBy({
        by: ["state"],
        where: { tenantId, queueId },
        _count: true,
      });
      return Object.fromEntries(
        Object.values(JobState).map((s) => [
          s,
          counts.find((c) => c.state === s)?._count ?? 0,
        ]),
      );
    }),
  );
  router.post(
    "/queues/:id/claim",
    route("worker", (tenant, worker, req) =>
      engine.claim(tenant, z.uuid().parse(req.params.id), worker),
    ),
  );
  router.post(
    "/jobs",
    route(
      "producer",
      (tenant, _, req) =>
        engine.enqueue(
          tenant,
          z
            .string()
            .regex(/^[!-~]{1,128}$/)
            .parse(req.get("Idempotency-Key")),
          submission.parse(req.body),
        ),
      202,
    ),
  );
  router.get(
    "/jobs",
    route("reader", async (tenantId, _, req) => {
      const { limit, cursor, queue, state } = z
        .strictObject({
          ...page,
          queue: name.optional(),
          state: z.enum(JobState).optional(),
        })
        .parse(req.query);
      const rows = await db.job.findMany({
        where: {
          tenantId,
          ...(cursor ? { id: { gt: cursor } } : {}),
          ...(queue ? { queue: { name: queue } } : {}),
          ...(state ? { state } : {}),
        },
        orderBy: { id: "asc" },
        take: limit + 1,
      });
      return paginate(rows.map(summary), limit);
    }),
  );
  router.get(
    "/jobs/:id",
    route("reader", async (tenantId, _, req) => {
      const j = await db.job.findFirst({
        where: { id: z.uuid().parse(req.params.id), tenantId },
      });
      if (!j) throw new NotFoundError();
      return summary(j);
    }),
  );
  router.post(
    "/jobs/:id/cancel",
    route("operator", (tenant, _, req) => {
      const { version, reason } = z
        .strictObject({
          version: z.string().regex(/^[1-9]\d{0,18}$/),
          reason: z.string().trim().min(1).max(500),
        })
        .parse(req.body);
      return engine.cancel(
        tenant,
        z.uuid().parse(req.params.id),
        BigInt(version),
        reason,
      );
    }),
  );
  router.post(
    "/jobs/:id/ack",
    route("worker", (tenant, worker, req) => {
      const { token } = z.strictObject({ token: z.uuid() }).parse(req.body);
      return engine.acknowledge(
        tenant,
        z.uuid().parse(req.params.id),
        worker,
        token,
      );
    }),
  );

  router.post(
    "/jobs/:id/fail",
    route("worker", (tenant, worker, req) =>
      engine.fail(
        tenant,
        z.uuid().parse(req.params.id),
        worker,
        failure.parse(req.body),
      ),
    ),
  );
  router.post(
    "/jobs/:id/retry",
    route(
      "operator",
      (tenant, operator, req) => {
        const { version, reason } = z
          .strictObject({
            version: z.string().regex(/^[1-9]\d{0,18}$/),
            reason: z.string().trim().min(1).max(500),
          })
          .parse(req.body);
        return engine.retry(
          tenant,
          z.uuid().parse(req.params.id),
          BigInt(version),
          reason,
          operator,
        );
      },
      202,
    ),
  );
  router.get(
    "/jobs/:id/attempts",
    route("reader", async (tenantId, _, req) => {
      const job = await db.job.findFirst({
        where: { tenantId, id: z.uuid().parse(req.params.id) },
        select: {
          attempts: {
            orderBy: { number: "asc" },
            select: {
              number: true,
              workerId: true,
              createdAt: true,
              deadline: true,
              endedAt: true,
              outcome: true,
              errorCode: true,
            },
          },
        },
      });
      if (!job) throw new NotFoundError();
      return job.attempts;
    }),
  );
  return router;
}
