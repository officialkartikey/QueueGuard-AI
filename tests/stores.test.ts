import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, it, expect, vi } from "vitest";
import { pino } from "pino";
import { readStores } from "../src/config/stores.ts";
import { openStores } from "../src/main/stores.ts";
import {
  repositories,
  transaction,
} from "../src/adapters/postgres/repositories.ts";

describe.runIf(process.env.npm_lifecycle_event === "test:integration")(
  "local persistence",
  () => {
    let stores: ReturnType<typeof openStores>;
    beforeAll(async () => {
      const config = readStores(process.env);
      for (const address of Object.values(config)) {
        const url = new URL(address);
        if (!["127.0.0.1", "localhost"].includes(url.hostname) || url.search)
          throw new Error("Use local stores");
      }
      stores = openStores(config, pino({ level: "silent" }));
      await vi.waitFor(async () => expect(await stores.ready()).toBe(true), {
        timeout: 6000,
      });
    }, 10000);
    afterAll(async () => {
      if (stores) await stores.close();
    });
    it("checks SQL and reconnects after socket loss", async () => {
      expect(await stores.db.$queryRaw`SELECT 1 AS ok`).toEqual([{ ok: 1 }]);
      expect(await stores.redis.ping()).toBe("PONG");
      stores.redis.disconnect(true);
      await vi.waitFor(async () => expect(await stores.ready()).toBe(true), {
        timeout: 6000,
      });
    }, 10000);
    it("isolates reads, writes history and outbox together and rolls back", async () => {
      const id = randomUUID();
      const rollback = new Error("intentional rollback");
      await expect(
        transaction(stores.db, async (tx) => {
          await tx.tenant.create({ data: { id, name: id } });
          const repo = repositories(tx, id);
          const queue = await repo.createQueue("example");
          expect(await repo.queue("example")).toEqual(queue);
          const jobId = randomUUID();
          await tx.job.create({
            data: {
              tenantId: id,
              id: jobId,
              rootId: jobId,
              queueId: queue.id,
              handler: "test",
              payload: {},
              policy: {},
              state: "scheduled",
              priority: 3,
            },
          });
          const event = await repo.appendEvent(jobId, 1n, "created", {});
          expect(await repo.history(jobId)).toEqual([event]);
          expect(
            (await repo.pendingEvents(new Date(Date.now() + 60000)))[0]
              ?.eventId,
          ).toBe(event.id);
          expect(await repositories(tx, randomUUID()).job(jobId)).toBeNull();
          throw rollback;
        }),
      ).rejects.toBe(rollback);
      expect(await stores.db.tenant.findUnique({ where: { id } })).toBeNull();
    });
    it("rejects duplicate queue names", async () => {
      await expect(
        transaction(stores.db, async (tx) => {
          const { id } = await tx.tenant.create({
            data: { name: randomUUID() },
          });
          const repo = repositories(tx, id);
          await repo.createQueue("same");
          await repo.createQueue("same");
          throw new Error("missing constraint");
        }),
      ).rejects.toMatchObject({ code: "P2002" });
    });
    it("rejects cross-tenant references", async () => {
      await expect(
        transaction(stores.db, async (tx) => {
          const a = await tx.tenant.create({ data: { name: randomUUID() } });
          const b = await tx.tenant.create({ data: { name: randomUUID() } });
          const queue = await repositories(tx, a.id).createQueue("example");
          const id = randomUUID();
          await tx.job.create({
            data: {
              tenantId: b.id,
              id,
              rootId: id,
              queueId: queue.id,
              handler: "test",
              payload: {},
              policy: {},
              state: "queued",
            },
          });
          throw new Error("missing constraint");
        }),
      ).rejects.toMatchObject({ code: "P2003" });
    });
  },
);
