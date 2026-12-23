import { PrismaClient } from "@prisma/client";
import { readStores } from "../config/stores.ts";
import { readConfig } from "../config/env.ts";
import { transaction } from "../adapters/postgres/repositories.ts";

const { DATABASE_URL } = readStores(process.env);
const url = new URL(DATABASE_URL);
if (
  readConfig(process.env).NODE_ENV !== "development" ||
  !["localhost", "127.0.0.1"].includes(url.hostname) ||
  url.pathname !== "/queueguard" ||
  url.search
)
  throw new Error("Seed requires local development database");
const db = new PrismaClient({ datasourceUrl: DATABASE_URL });
try {
  await transaction(db, async (tx) => {
    const name = "local-development";
    const { id: tenantId } = await tx.tenant.upsert({
      where: { name },
      update: {},
      create: { name },
    });
    const identity = { tenantId, issuer: "local", subject: "developer" };
    await tx.user.upsert({
      where: { tenantId_issuer_subject: identity },
      update: {},
      create: { ...identity, roles: ["operator", "reader", "producer"] },
    });
    const queue = { tenantId, name: "default" };
    await tx.queue.upsert({
      where: { tenantId_name: queue },
      update: {},
      create: queue,
    });
  });
} finally {
  await db.$disconnect();
}
