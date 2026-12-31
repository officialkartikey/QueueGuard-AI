import { execFileSync, fork } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";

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
    let databaseUrl: string;
    let time = Date.UTC(2040, 0, 1);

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
      databaseUrl = isolated.href;
      execFileSync(
        process.execPath,
        ["node_modules/prisma/build/index.js", "migrate", "deploy"],
        { env: { ...process.env, DATABASE_URL: config.DATABASE_URL } },
      );
      stores = openStores(config, logger);
      await vi.waitFor(async () => expect(await stores.ready()).toBe(true));
      service = engine(
        stores.db,
        stores.redis,
        logger,
        async () => new Date(time),
      );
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
          id: worker,
          digest: digest(token),
          label: "test",
          expiresAt: new Date(Date.now() + 300000),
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
        const peer = engine(
          stores.db,
          client,
          logger,
          async () => new Date(time),
        );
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

    it("deduplicates failure and promotion, then succeeds after two temporary failures", async () => {
      const q = await queue();
      await service.enqueue(
        tenant,
        randomUUID(),
        input(q.name, { retry: { jitter: 0 } }),
      );
      const [ready, delayed] = keys(tenant, q.id);
      for (const [i, errorCode] of (
        ["NETWORK_TIMEOUT", "DEPENDENCY_UNAVAILABLE"] as const
      ).entries()) {
        const j = (await service.claim(tenant, q.id, worker))!;
        const report = () =>
          service.fail(tenant, j.id, worker, { token: j.token, errorCode });
        await expect(
          service.fail(tenant, j.id, randomUUID(), {
            token: j.token,
            errorCode,
          }),
        ).rejects.toMatchObject({ status: 409 });
        const results = await Promise.all([report(), report()]);
        expect(results[0]).toEqual(results[1]);
        expect(await stores.redis.zcard(delayed!)).toBe(1);
        time += 1000 * 2 ** i - 1;
        await service.tick();
        expect(await service.claim(tenant, q.id, worker)).toBeNull();
        time++;
        await Promise.all([service.tick(), service.tick()]);
        expect(await stores.redis.zcard(delayed!)).toBe(0);
        expect(await stores.redis.zcard(ready!)).toBe(1);
      }
      const last = (await service.claim(tenant, q.id, worker))!;
      expect(last.attemptCount).toBe(3);
      expect(
        (await service.acknowledge(tenant, last.id, worker, last.token)).state,
      ).toBe("succeeded");
    }, 20000);
    it("exhausts a persistent failure after crash recovery", async () => {
      const q = await queue();
      await service.enqueue(
        tenant,
        randomUUID(),
        input(q.name, {
          timeoutMs: 1000,
          maxAttempts: 2,
          retry: { jitter: 0 },
        }),
      );
      const j = (await service.claim(tenant, q.id, worker))!;
      time += 1000;
      await service.tick();
      await expect(
        service.fail(tenant, j.id, worker, {
          token: j.token,
          errorCode: "TIMEOUT",
        }),
      ).rejects.toMatchObject({ status: 409 });
      time += 1000;
      await service.tick();
      const next = (await service.claim(tenant, q.id, worker))!;
      expect(
        (
          await service.fail(tenant, j.id, worker, {
            token: next.token,
            errorCode: "DEPENDENCY_UNAVAILABLE",
          })
        ).state,
      ).toBe("dead");
      expect(
        await service.db.deadLetterRecord.count({ where: { jobId: j.id } }),
      ).toBe(1);
    });
    it("stops validation failures, replays once and cancels a pending retry", async () => {
      const q = await queue();
      await service.enqueue(tenant, randomUUID(), input(q.name));
      const j = (await service.claim(tenant, q.id, worker))!;
      const app = request(
        createApp(readConfig({}), logger, stores.ready, service),
      );
      const auth = { Authorization: "Bearer " + token };
      const path = "/v1/jobs/" + j.id;
      const dead = await app
        .post(path + "/fail")
        .set(auth)
        .send({ token: j.token, errorCode: "VALIDATION" })
        .expect(200);
      expect(dead.body.data.state).toBe("dead");
      const history = await app
        .get(path + "/attempts")
        .set(auth)
        .expect(200);
      expect(history.body.data).toMatchObject([
        { number: 1, outcome: "failed", errorCode: "VALIDATION" },
      ]);
      expect(history.text).not.toContain(j.token);
      const replay = () =>
        app
          .post(path + "/retry")
          .set(auth)
          .send({
            version: dead.body.data.version,
            reason: "corrected dependency",
          })
          .expect(202);
      const [a, b] = await Promise.all([replay(), replay()]);
      expect(a.body.data.id).toBe(b.body.data.id);
      const child = (await service.claim(tenant, q.id, worker))!;
      expect(child.rootId).toBe(j.id);
      const waiting = await service.fail(tenant, child.id, worker, {
        token: child.token,
        errorCode: "RATE_LIMITED",
        retryAfterMs: 5000,
      });
      expect(Date.parse(waiting.dueAt)).toBe(time + 5000);
      await service.cancel(tenant, child.id, BigInt(waiting.version), "stop");
      time += 5000;
      await service.tick();
      expect(await service.claim(tenant, q.id, worker)).toBeNull();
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
          runAt: new Date(time + 1500).toISOString(),
        }),
      );
      for (const priority of [10, 0, -1]) {
        const job = await service.claim(tenant, q.id, worker);
        expect(job?.priority).toBe(priority);
        await service.acknowledge(tenant, job!.id, worker, job!.token);
      }
      expect(await service.claim(tenant, q.id, worker)).toBeNull();
      time += 1500;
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
      time += 1000;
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

    it("runs independent processes, renews, fences a killed worker and drains its replacement", async () => {
      const q = await queue();
      const live = engine(stores.db, stores.redis, logger);
      const start = () =>
        fork("src/main/worker.ts", [], {
          execArgv: [],
          env: {
            ...process.env,
            DATABASE_URL: databaseUrl,
            WORKER_TENANT: tenant,
            WORKER_QUEUE: q.name,
            WORKER_CONCURRENCY: "1",
            WORKER_WEBHOOK_URL: "",
            LOG_LEVEL: "warn",
            SHUTDOWN_TIMEOUT_MS: "20000",
          },
        });
      const children = [start(), start()];
      const where = { tenantId: tenant, name: "runtime:" + q.name };
      const poll = { timeout: 20000, interval: 150 };
      try {
        await vi.waitFor(
          async () => expect(await live.db.worker.count({ where })).toBe(2),
          poll,
        );
        const submit = (durationMs: number, timeoutMs = 20000) =>
          live.enqueue(
            tenant,
            randomUUID(),
            input(q.name, {
              type: "demo.image",
              payload: { width: 10, height: 20, durationMs },
              timeoutMs,
              maxAttempts: timeoutMs === 1000 ? 1 : 2,
              retry: { baseDelayMs: 20, jitter: 0 },
            }),
          );
        await Promise.all([submit(7300), submit(7300)]);
        const jobs = () =>
          live.db.job.findMany({
            where: { queueId: q.id },
            include: { attempts: true },
          });
        await vi.waitFor(
          async () =>
            expect(
              (await jobs()).filter((j) => j.state === "running"),
            ).toHaveLength(2),
          poll,
        );
        const initial = await jobs();
        expect(new Set(initial.map((j) => j.attempts[0]!.workerId)).size).toBe(
          2,
        );
        await submit(1800, 1000);
        expect((await jobs()).filter((j) => j.state === "queued")).toHaveLength(
          1,
        );
        expect(children[0]!.kill("SIGKILL")).toBe(true);
        await vi.waitFor(async () => {
          await live.tick();
          const rows = await jobs();
          expect(rows.filter((j) => j.state === "succeeded")).toHaveLength(1);
          expect(rows.filter((j) => j.attemptCount === 2)).toHaveLength(1);
        }, poll);
        const recovered = (await jobs()).find((j) => j.attemptCount === 2)!;
        const old = recovered.attempts.find((a) => a.number === 1)!;
        expect(old.outcome).toBe("expired");
        expect(
          (
            await live.db.worker.findUniqueOrThrow({
              where: { id: old.workerId },
            })
          ).stoppedAt,
        ).toBeTruthy();
        for (const action of [
          () => live.acknowledge(tenant, recovered.id, old.workerId, old.id),
          () => live.renew(tenant, old.workerId, recovered.id, old.id),
        ])
          await expect(action()).rejects.toMatchObject({ status: 409 });
        children[1]!.send("shutdown");
        await vi.waitFor(async () => {
          await live.tick();
          expect(children[1]!.exitCode).toBe(0);
          expect(
            (await jobs()).filter((j) => j.state === "succeeded"),
          ).toHaveLength(2);
          expect(
            (await jobs()).filter(
              (j) => j.state === "dead" && j.errorCode === "TIMEOUT",
            ),
          ).toHaveLength(1);
          expect(
            await live.db.worker.count({
              where: { ...where, stoppedAt: null },
            }),
          ).toBe(0);
        }, poll);
      } finally {
        for (const child of children)
          if (child.exitCode === null && !child.killed) child.kill();
      }
    }, 65000);
  },
);
