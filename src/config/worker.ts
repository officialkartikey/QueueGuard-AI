import { z } from "zod";
import { name } from "../domain/queue.ts";

const config = z.object({
  WORKER_TENANT: name.default("local-development"),
  WORKER_QUEUE: name.default("default"),
  WORKER_CONCURRENCY: z
    .string()
    .regex(/^\d+$/)
    .default("4")
    .transform(Number)
    .pipe(z.int().min(1).max(32)),
  WORKER_WEBHOOK_URL: z
    .string()
    .default("")
    .refine((value) => {
      if (!value) return true;
      if (!URL.canParse(value)) return false;
      const url = new URL(value);
      return (
        url.protocol === "https:" && !url.username && !url.password && !url.hash
      );
    }),
});
export function workerConfig(env: NodeJS.ProcessEnv) {
  const parsed = config.safeParse(env);
  if (!parsed.success)
    throw new Error(
      "Invalid worker configuration: " +
        parsed.error.issues.map((i) => i.path[0]).join(", "),
    );
  return parsed.data;
}
