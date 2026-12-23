import { randomBytes } from "node:crypto";
import { PrismaClient } from "@prisma/client";
import { readStores } from "../config/stores.ts";
import { readConfig } from "../config/env.ts";
import { digest } from "../domain/queue.ts";

const { DATABASE_URL } = readStores(process.env);
const url = new URL(DATABASE_URL);
if (
  readConfig(process.env).NODE_ENV !== "development" ||
  !["localhost", "127.0.0.1"].includes(url.hostname) ||
  url.pathname !== "/queueguard" ||
  url.search
)
  throw new Error("Local development only");
const db = new PrismaClient({ datasourceUrl: DATABASE_URL });
try {
  const { id: tenantId } = await db.tenant.findUniqueOrThrow({
    where: { name: "local-development" },
  });
  const identity = { tenantId, issuer: "local", subject: "queue-tester" };
  const user = await db.user.upsert({
    where: { tenantId_issuer_subject: identity },
    update: {},
    create: {
      ...identity,
      roles: ["producer", "worker", "operator", "reader"],
    },
  });
  const token = randomBytes(32).toString("base64url");
  await db.apiKey.create({
    data: {
      tenantId: user.tenantId,
      userId: user.id,
      digest: digest(token),
      label: "local testing",
      expiresAt: new Date(Date.now() + 86400000),
    },
  });
  process.stdout.write(token);
} finally {
  await db.$disconnect();
}
