import { z } from "zod";
const integer = (fallback: string, max: number) =>
  z
    .string()
    .regex(/^\d+$/)
    .default(fallback)
    .transform(Number)
    .pipe(z.number().int().min(1).max(max));
const origin = z.string().refine((value) => {
  if (!URL.canParse(value)) return false;
  const url = new URL(value);
  return ["http:", "https:"].includes(url.protocol) && url.origin === value;
});
const schema = z.object({
  NODE_ENV: z
    .enum(["development", "production", "test"])
    .default("development"),
  QUEUE_MAX_ACTIVE: integer("10000", 1000000),
  DLQ_BULK_LIMIT: integer("20", 100),
  DLQ_RETENTION_DAYS: integer("30", 3650),
  PORT: integer("3000", 65535),
  LOG_LEVEL: z
    .enum(["trace", "debug", "info", "warn", "error", "fatal", "silent"])
    .default("info"),
  SHUTDOWN_TIMEOUT_MS: integer("10000", 120000),
  CORS_ORIGINS: z
    .string()
    .default("")
    .transform((s) => (s.trim() ? s.split(",").map((v) => v.trim()) : []))
    .pipe(z.array(origin)),
});
export type Config = z.infer<typeof schema>;
export function readConfig(env: NodeJS.ProcessEnv) {
  const result = schema.safeParse(env);
  if (!result.success)
    throw new Error(
      "Invalid configuration for " +
        result.error.issues.map((i) => i.path.join(".")).join(", "),
    );
  return result.data;
}
