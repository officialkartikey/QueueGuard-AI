import { execFileSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { describe, it, expect, vi, beforeAll, afterAll } from "vitest";
import { pino } from "pino";
import { readStores } from "../src/config/stores.ts";
import { openStores } from "../src/main/stores.ts";
import { submission } from "../src/domain/queue.ts";
import { keys, projection } from "../src/adapters/redis/queue.ts";
import { engine } from "../src/services/queue.ts";
import { runWorker } from "../src/services/worker.ts";
import { workerConfig } from "../src/config/worker.ts";
import { deliverWithReceipt } from "../src/services/effects.ts";
import { localLink } from "./local-link.ts";
type Stores = ReturnType<typeof openStores>;
type Link = Awaited<ReturnType<typeof localLink>>;
describe.runIf(process.env.npm_lifecycle_event === "test:faults")(
  "local fault injection",
  () => {
    const tenantId = randomUUID(),
      worker = randomUUID(),
      logger = pino({ level: "silent" });
    let pg: Link, redis: Link, control: Stores, client: Stores;
    const poll = { interval: 100, timeout: 12000 };
    const queue = () =>
      control.db.queue.create({ data: { tenantId, name: randomUUID() } });
    const input = (queue: string) =>
      submission.parse({
        queue,
        type: "webhook.deliver",
        payload: { event: "demo", message: "test" },
        timeoutMs: 1500,
        maxAttempts: 2,
        retry: { baseDelayMs: 10, jitter: 0 },
      });
    beforeAll(async () => {
      const config = readStores(process.env);
      pg = await localLink(config.DATABASE_URL);
      redis = await localLink(config.REDIS_URL);
      const isolate = (s: string) => {
        const url = new URL(s);
        url.searchParams.set("schema", "fault_" + tenantId.replaceAll("-", ""));
        return url.href;
      };
      const DATABASE_URL = isolate(config.DATABASE_URL);
      execFileSync(
        process.execPath,
        ["node_modules/prisma/build/index.js", "migrate", "deploy"],
        { env: { ...process.env, DATABASE_URL } },
      );
      control = openStores({ ...config, DATABASE_URL }, logger);
      client = openStores(
        { DATABASE_URL: isolate(pg.url), REDIS_URL: redis.url },
        logger,
      );
      await vi.waitFor(
        async () =>
          expect((await control.ready()) && (await client.ready())).toBe(true),
        poll,
      );
      await control.db.tenant.create({
        data: { id: tenantId, name: tenantId },
      });
    }, 30000);
    afterAll(async () => {
      await Promise.all([control?.close(), client?.close()]);
      await Promise.all([pg?.close(), redis?.close()]);
    });
    it("preserves a committed claim through a Redis disconnect and repairs after restart", async () => {
      const q = await queue();
      const live = engine(client.db, client.redis, logger);
      await live.enqueue(tenantId, randomUUID(), input(q.name));
      const interrupted = engine(client.db, client.redis, logger, async () => {
        redis.cut();
        return new Date();
      });
      try {
        const job = (await interrupted.claim(tenantId, q.id, worker))!;
        expect(job.attemptCount).toBe(1);
        expect(
          (await live.acknowledge(tenantId, job.id, worker, job.token)).state,
        ).toBe("succeeded");
        await live.enqueue(tenantId, "offline", input(q.name));
        await expect(live.claim(tenantId, q.id, worker)).rejects.toMatchObject({
          status: 503,
        });
      } finally {
        redis.restore();
      }
      await vi.waitFor(
        async () => expect(await client.ready()).toBe(true),
        poll,
      );
      const restart = engine(client.db, client.redis, logger);
      await Promise.all([restart.tick(), live.tick()]);
      const ready = keys(tenantId, q.id)[0]!;
      expect(await client.redis.zcard(ready)).toBe(1);
      const next = (await restart.claim(tenantId, q.id, worker))!;
      await restart.acknowledge(tenantId, next.id, worker, next.token);
      expect(await restart.claim(tenantId, q.id, worker)).toBeNull();
    }, 20000);
    it("recovers a lease abandoned before SQL admission and an interrupted dispatcher", async () => {
      const q = await queue();
      const service = engine(control.db, control.redis, logger);
      await service.enqueue(tenantId, randomUUID(), input(q.name));
      const [id] = (await projection(control.redis).reserve(
        tenantId,
        q.id,
        randomUUID(),
      ))!;
      await control.db.outboxEvent.updateMany({
        where: { event: { jobId: id } },
        data: { dispatchToken: randomUUID(), dispatchUntil: new Date(0) },
      });
      await control.redis.zadd(keys(tenantId, q.id)[4]!, 0, id);
      const restarted = engine(client.db, client.redis, logger);
      await Promise.all([restarted.tick(), service.tick()]);
      expect(
        await control.db.outboxEvent.count({
          where: { event: { jobId: id }, publishedAt: null },
        }),
      ).toBe(0);
      const winners = (
        await Promise.all([
          restarted.claim(tenantId, q.id, worker),
          service.claim(tenantId, q.id, worker),
        ])
      ).filter((x) => x !== null);
      expect(winners).toHaveLength(1);
      expect(winners[0]!.attemptCount).toBe(1);
      await service.acknowledge(tenantId, id, worker, winners[0]!.token);
    }, 10000);
    it("bounds racing submissions and rejects replay at capacity without changing history", async () => {
      const q = await queue();
      const capped = engine(
        control.db,
        control.redis,
        logger,
        undefined,
        30,
        1,
      );
      const first = input(q.name);
      const results = await Promise.allSettled(
        Array.from({ length: 8 }, (_, n) =>
          capped.enqueue(tenantId, q.name + n, first),
        ),
      );
      const winner = results.findIndex((r) => r.status === "fulfilled");
      expect(results.filter((r) => r.status === "fulfilled")).toHaveLength(1);
      for (const result of results)
        if (result.status === "rejected")
          expect(result.reason).toMatchObject({ status: 429 });
      expect(await capped.enqueue(tenantId, q.name + winner, first)).toEqual(
        (results[winner] as PromiseFulfilledResult<unknown>).value,
      );
      const job = (await capped.claim(tenantId, q.id, worker))!;
      const dead = await capped.fail(tenantId, job.id, worker, {
        token: job.token,
        errorCode: "PERMANENT",
      });
      await capped.enqueue(tenantId, randomUUID(), first);
      await expect(
        capped.dlq.replay(
          tenantId,
          [{ id: job.id, version: dead.version }],
          { requestId: "test", userId: worker },
          "capacity",
          true,
        ),
      ).rejects.toMatchObject({ status: 429 });
      expect(await control.db.job.count({ where: { parentId: job.id } })).toBe(
        0,
      );
      const live = (await capped.claim(tenantId, q.id, worker))!;
      await capped.acknowledge(tenantId, live.id, worker, live.token);
    }, 15000);
    it("does not resend a confirmed webhook after missing ACK, lease expiry and restart", async () => {
      const q = await queue();
      let time = Date.now() + 60000;
      const clock = async () => new Date(time);
      const service = engine(control.db, control.redis, logger, clock);
      await service.enqueue(tenantId, randomUUID(), input(q.name));
      const first = (await service.claim(tenantId, q.id, worker))!;
      const send = vi.fn(async () => ({ status: 204 }));
      await deliverWithReceipt(control.db, { ...first, tenantId }, send);
      time += 1500;
      await service.tick();
      time += 10;
      const restart = engine(client.db, client.redis, logger, clock);
      await restart.tick();
      const second = (await restart.claim(tenantId, q.id, worker))!;
      await expect(
        service.acknowledge(tenantId, first.id, worker, first.token),
      ).rejects.toMatchObject({ status: 409 });
      expect(
        await deliverWithReceipt(client.db, { ...second, tenantId }, send),
      ).toEqual({ status: 204 });
      expect(send).toHaveBeenCalledTimes(1);
      await restart.acknowledge(tenantId, second.id, worker, second.token);
    }, 15000);

    it("reschedules a failed outbox write and releases untouched dispatch leases", async () => {
      const q = await queue();
      const service = engine(client.db, client.redis, logger);
      await service.reconcile();
      await service.enqueue(tenantId, randomUUID(), input(q.name));
      await service.enqueue(tenantId, randomUUID(), input(q.name));
      const where = { event: { job: { queueId: q.id } } };
      const fault = vi
        .spyOn(client.redis, "eval")
        .mockRejectedValueOnce(new Error("injected write timeout"));
      try {
        await service.reconcile();
      } finally {
        fault.mockRestore();
      }
      const rows = await control.db.outboxEvent.findMany({ where });
      expect(rows).toHaveLength(2);
      expect(
        rows.every(
          (r) => !r.dispatchToken && !r.dispatchUntil && !r.publishedAt,
        ),
      ).toBe(true);
      expect(rows.map((r) => r.failures).sort()).toEqual([0, 1]);
      expect(rows.find((r) => r.failures)!.nextTryAt.getTime()).toBeGreaterThan(
        rows[0]!.createdAt.getTime(),
      );
      await control.db.outboxEvent.updateMany({
        where,
        data: { nextTryAt: new Date(0) },
      });
      await service.reconcile();
      expect(
        await control.db.outboxEvent.count({
          where: { ...where, publishedAt: null },
        }),
      ).toBe(0);
      expect(await client.redis.zcard(keys(tenantId, q.id)[0]!)).toBe(2);
    }, 10000);
    it("serializes conflicting settlements and fences stale sends before network I/O", async () => {
      const q = await queue();
      const service = engine(client.db, client.redis, logger);
      await service.enqueue(tenantId, randomUUID(), input(q.name));
      const job = (await service.claim(tenantId, q.id, worker))!;
      const results = await Promise.allSettled([
        service.acknowledge(tenantId, job.id, worker, job.token),
        service.fail(tenantId, job.id, worker, {
          token: job.token,
          errorCode: "PERMANENT",
        }),
      ]);
      expect(results.filter((r) => r.status === "fulfilled")).toHaveLength(1);
      expect(results.find((r) => r.status === "rejected")).toMatchObject({
        reason: { status: 409 },
      });
      const send = vi.fn(async () => ({ status: 204 }));
      await expect(
        deliverWithReceipt(client.db, { ...job, tenantId }, send),
      ).rejects.toMatchObject({ status: 409 });
      expect(send).not.toHaveBeenCalled();
      const dbJob = await control.db.job.findUniqueOrThrow({
        where: { id: job.id },
        include: { attempts: true, events: true, deadLetter: true },
      });
      expect(dbJob.attempts).toHaveLength(1);
      expect(dbJob.events).toHaveLength(3);
      expect(Boolean(dbJob.deadLetter)).toBe(dbJob.state === "dead");
    }, 10000);
    it("fails closed during PostgreSQL outage and re-registers a worker after reconnect", async () => {
      const q = await queue();
      const service = engine(client.db, client.redis, logger);
      const stop = new AbortController();
      const running = runWorker(
        service,
        workerConfig({
          WORKER_QUEUE: q.name,
          WORKER_TENANT: tenantId,
          WORKER_CONCURRENCY: "1",
        }),
        logger,
        stop,
      );
      let failure: unknown;
      running.catch((error) => {
        failure = error;
      });
      const where = { tenantId, name: "runtime:" + q.name };
      try {
        await vi.waitFor(
          async () => expect(await control.db.worker.count({ where })).toBe(1),
          poll,
        );
        pg.cut();
        try {
          await expect(
            service.enqueue(tenantId, randomUUID(), input(q.name)),
          ).rejects.toThrow();
          expect(await control.db.job.count({ where: { queueId: q.id } })).toBe(
            0,
          );
          await new Promise((resolve) => setTimeout(resolve, 3200));
        } finally {
          pg.restore();
        }
        await vi.waitFor(async () => {
          if (failure) throw failure;
          expect(await control.db.worker.count({ where })).toBeGreaterThan(1);
        }, poll);
        await service.enqueue(
          tenantId,
          randomUUID(),
          submission.parse({
            queue: q.name,
            type: "data.process",
            payload: { values: [1, 2] },
          }),
        );
        await vi.waitFor(
          async () =>
            expect(
              await control.db.job.count({
                where: { queueId: q.id, state: "succeeded" },
              }),
            ).toBe(1),
          poll,
        );
      } finally {
        stop.abort();
        await running;
      }
    }, 35000);
  },
);
