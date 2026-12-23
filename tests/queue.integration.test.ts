import { execFileSync } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import { beforeAll, afterAll, it, expect, describe, vi } from "vitest";
import { pino } from "pino";
import request from "supertest";
import { readConfig } from "../src/config/env.ts";
import { readStores } from "../src/config/stores.ts";
import { openStores } from "../src/main/stores.ts";
import { engine, type Engine } from "../src/services/queue.ts";
import { digest, submission } from "../src/domain/queue.ts";
import { keys, projection } from "../src/adapters/redis/queue.ts";
import { createApp } from "../src/adapters/http/app.ts";

describe.runIf(process.env.npm_lifecycle_event === "test:integration")(
  "queue",
  () => {
    let stores: ReturnType<typeof openStores>;
    let service: Engine;
    const tenant = randomUUID(),
      worker = randomUUID(),
      logger = pino({ level: "silent" });
    const token = randomBytes(32).toString("base64url");
    const input = (queue: string, options: Record<string, unknown> = {}) =>
      submission.parse({ queue, type: "task", payload: { n: 1 }, ...options });
    const queue = () =>
      service.db.queue.create({
        data: { tenantId: tenant, name: randomUUID() },
      });
    beforeAll(async () => {
      const config = readStores(process.env);
      for (const value of Object.values(config)) {
        const url = new URL(value);
        if (!["localhost", "127.0.0.1"].includes(url.hostname) || url.search)
          throw new Error("Local tests only");
      }
      const isolated = new URL(config.DATABASE_URL);
      isolated.searchParams.set("schema", "test_" + tenant.replaceAll("-", ""));
      config.DATABASE_URL = isolated.href;
      execFileSync(
        process.execPath,
        ["node_modules/prisma/build/index.js", "migrate", "deploy"],
        { env: { ...process.env, DATABASE_URL: config.DATABASE_URL } },
      );
      stores = openStores(config, logger);
      await vi.waitFor(async () => expect(await stores.ready()).toBe(true));
      service = engine(stores.db, stores.redis, logger);
      await service.db.tenant.create({ data: { id: tenant, name: tenant } });
      const user = await service.db.user.create({
        data: {
          tenantId: tenant,
          issuer: "test",
          subject: "test",
          roles: ["producer", "reader", "worker", "operator"],
        },
      });
      await service.db.apiKey.create({
        data: {
          tenantId: tenant,
          userId: user.id,
          digest: digest(token),
          label: "test",
          expiresAt: new Date(Date.now() + 60000),
        },
      });
    }, 30000);
    it("repairs a committed job after Redis is unavailable and replays an unmarked write", async () => {
      const q = await queue();
      const offline = stores.redis.duplicate({ lazyConnect: true });
      offline.disconnect();
      const unavailable = engine(stores.db, offline, logger);
      await unavailable.enqueue(tenant, randomUUID(), input(q.name));
      const job = await service.db.job.findFirstOrThrow({
        where: { queueId: q.id },
      });
      const [ready] = keys(tenant, q.id);
      expect(await stores.redis.zcard(ready!)).toBe(0);
      const where = { event: { jobId: job.id } };
      expect(
        await service.db.outboxEvent.count({
          where: { ...where, publishedAt: null },
        }),
      ).toBe(1);
      await service.tick();
      expect(await stores.redis.zcard(ready!)).toBe(1);
      expect(
        await service.db.outboxEvent.count({
          where: { ...where, publishedAt: null },
        }),
      ).toBe(0);
      await service.db.outboxEvent.updateMany({
        where,
        data: { publishedAt: null },
      });
      await service.tick();
      expect(await stores.redis.zcard(ready!)).toBe(1);
      await service.cancel(tenant, job.id, 1n, "test");
    });
    it("serializes cancellation against a separate Redis claimant", async () => {
      const client = stores.redis.duplicate({ lazyConnect: true });
      try {
        await client.connect();
        const peer = engine(stores.db, client, logger);
        const q = await queue();
        await service.enqueue(tenant, randomUUID(), input(q.name));
        const job = await service.db.job.findFirstOrThrow({
          where: { queueId: q.id },
        });
        const [claim, cancel] = await Promise.allSettled([
          peer.claim(tenant, q.id, worker),
          service.cancel(tenant, job.id, 1n, "race"),
        ]);
        if (claim.status === "rejected") throw claim.reason;
        if (claim.value) {
          expect(cancel).toMatchObject({
            status: "rejected",
            reason: { status: 409 },
          });
          await peer.acknowledge(tenant, job.id, worker, claim.value.token);
        } else
          expect(cancel).toMatchObject({
            status: "fulfilled",
            value: { state: "cancelled" },
          });
        expect(await service.claim(tenant, q.id, worker)).toBeNull();
      } finally {
        client.disconnect();
      }
    });
    it("reclaims abandoned reservations without charging attempts", async () => {
      const q = await queue();
      await service.enqueue(tenant, randomUUID(), input(q.name));
      const [id] = (await projection(stores.redis).reserve(
        tenant,
        q.id,
        randomUUID(),
      ))!;
      await service.tick();
      expect(await service.claim(tenant, q.id, worker)).toBeNull();
      await stores.redis.zadd(keys(tenant, q.id)[4]!, 0, id);
      await service.tick();
      const claim = await service.claim(tenant, q.id, worker);
      expect(claim?.attemptCount).toBe(1);
      await service.acknowledge(tenant, id, worker, claim!.token);
    });
    afterAll(async () => {
      if (stores) await stores.close();
    });
    it("deduplicates concurrent producers and admits one worker", async () => {
      const q = await queue();
      const results = await Promise.all(
        Array.from({ length: 12 }, () =>
          service.enqueue(tenant, "same", input(q.name)),
        ),
      );
      for (const item of results) expect(item).toEqual(results[0]);
      await expect(
        service.enqueue(tenant, "same", input(q.name, { priority: 8 })),
      ).rejects.toMatchObject({ status: 409 });
      expect(await service.db.job.count({ where: { queueId: q.id } })).toBe(1);
      const claims = await Promise.all(
        Array.from({ length: 24 }, () =>
          service.claim(tenant, q.id, randomUUID()),
        ),
      );
      const winners = claims.filter((c) => c !== null);
      expect(winners).toHaveLength(1);
      const job = winners[0]!;
      const attempt = await service.db.jobAttempt.findUniqueOrThrow({
        where: { id: job.token },
      });
      await expect(
        service.acknowledge(tenant, job.id, worker, job.token),
      ).rejects.toMatchObject({ status: 409 });
      await expect(
        service.cancel(tenant, job.id, 2n, "test"),
      ).rejects.toMatchObject({ status: 409 });
      expect(
        (await service.acknowledge(tenant, job.id, attempt.workerId, job.token))
          .state,
      ).toBe("succeeded");
      expect(
        (await service.acknowledge(tenant, job.id, attempt.workerId, job.token))
          .state,
      ).toBe("succeeded");
    });
    it("orders by priority and excludes delayed jobs until promotion", async () => {
      const q = await queue();
      for (const priority of [0, 10, -1])
        await service.enqueue(
          tenant,
          randomUUID(),
          input(q.name, { priority }),
        );
      await service.enqueue(
        tenant,
        randomUUID(),
        input(q.name, {
          priority: 99,
          runAt: new Date(Date.now() + 1500).toISOString(),
        }),
      );
      for (const priority of [10, 0, -1]) {
        const job = await service.claim(tenant, q.id, worker);
        expect(job?.priority).toBe(priority);
        await service.acknowledge(tenant, job!.id, worker, job!.token);
      }
      expect(await service.claim(tenant, q.id, worker)).toBeNull();
      await delay(1550);
      await service.tick();
      const j = await service.claim(tenant, q.id, worker);
      expect(j?.priority).toBe(99);
      await service.acknowledge(tenant, j!.id, worker, j!.token);
    }, 15000);
    it("recovers lost ready membership and rejects stale projections after cancellation", async () => {
      const q = await queue();
      await service.enqueue(tenant, randomUUID(), input(q.name));
      await service.tick();
      const job = await service.db.job.findFirstOrThrow({
        where: { queueId: q.id },
      });
      const [ready] = keys(tenant, q.id);
      await stores.redis.zremrangebyrank(ready!, 0, -1);
      await service.tick();
      expect(await stores.redis.zcard(ready!)).toBe(1);
      await service.cancel(tenant, job.id, 1n, "cancel");
      await projection(stores.redis).put(job);
      expect(await service.claim(tenant, q.id, worker)).toBeNull();
    });
    it("expires leases and fences stale acknowledgements", async () => {
      const q = await queue();
      await service.enqueue(
        tenant,
        randomUUID(),
        input(q.name, { timeoutMs: 1000, maxAttempts: 1 }),
      );
      const j = await service.claim(tenant, q.id, worker);
      await delay(1100);
      await expect(
        service.acknowledge(tenant, j!.id, worker, j!.token),
      ).rejects.toMatchObject({ status: 409 });
      await service.tick();
      expect(
        (await service.db.job.findUniqueOrThrow({ where: { id: j!.id } }))
          .state,
      ).toBe("dead");
    });
    it("secures HTTP routes, bounds pagination and honors pause", async () => {
      const app = request(
        createApp(readConfig({}), logger, stores.ready, service),
      );
      const auth = { Authorization: "Bearer " + token };
      await app.get("/v1/jobs").expect(401);
      const name = randomUUID();
      const created = await app
        .post("/v1/queues")
        .set(auth)
        .send({ name })
        .expect(201);
      const base = "/v1/queues/" + created.body.data.id;
      await app
        .post(base + "/pause")
        .set(auth)
        .expect(200);
      const result = await app
        .post("/v1/jobs")
        .set(auth)
        .set("Idempotency-Key", name)
        .send(input(name))
        .expect(202);
      expect(
        (
          await app
            .post(base + "/claim")
            .set(auth)
            .expect(200)
        ).body.data,
      ).toBeNull();
      await app.get("/v1/jobs?limit=101").set(auth).expect(400);
      expect(
        (await app.get("/v1/jobs?limit=1").set(auth).expect(200)).body.data
          .items,
      ).toHaveLength(1);
      expect(
        (
          await app
            .get(base + "/stats")
            .set(auth)
            .expect(200)
        ).body.data.queued,
      ).toBe(1);
      await app
        .post(base + "/resume")
        .set(auth)
        .expect(200);
      const claim = await app
        .post(base + "/claim")
        .set(auth)
        .expect(200);
      await app
        .post("/v1/jobs/" + result.body.data.id + "/ack")
        .set(auth)
        .send({ token: claim.body.data.token })
        .expect(200);
    });
  },
);
