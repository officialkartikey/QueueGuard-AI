import { retryPolicy } from "./retry.ts";
import { createHash } from "node:crypto";
import type { Job, JobState } from "@prisma/client";
import { z } from "zod";
import { AppError } from "../adapters/http/errors.ts";

export const name = z.string().regex(/^[A-Za-z0-9_-][A-Za-z0-9_.-]{0,127}$/);
export const timeout = z.number().int().min(1000).max(3600000).default(300000);
export const submission = z.strictObject({
  queue: name,
  type: name,
  payload: z.record(z.string(), z.json()),
  priority: z.int().min(-1000).max(1000).default(0),
  runAt: z.iso.datetime().optional(),
  timeoutMs: timeout,
  retry: retryPolicy.optional(),
  maxAttempts: z.int().min(1).max(20).default(5),
});
export type Submission = z.infer<typeof submission>;
const transitions: Record<JobState, JobState[]> = {
  scheduled: ["queued", "cancelled"],
  queued: ["running", "cancelled"],
  running: ["succeeded", "retry_wait", "dead"],
  retry_wait: ["queued", "cancelled"],
  dead: [],
  succeeded: [],
  cancelled: [],
};
export function conflict() {
  return new AppError(
    409,
    "CONFLICT",
    "State, ownership or idempotency conflict",
  );
}
export function requireTransition(from: JobState, to: JobState) {
  if (!transitions[from].includes(to)) throw conflict();
}
export function digest(value: string) {
  return createHash("sha256").update(value).digest("hex");
}
export function fingerprint(value: unknown) {
  return digest(
    JSON.stringify(value, (_, item) =>
      item && typeof item === "object" && !Array.isArray(item)
        ? Object.fromEntries(
            Object.keys(item)
              .sort()
              .map((k) => [k, item[k]]),
          )
        : item,
    ),
  );
}
export function summary(j: Job) {
  return {
    id: j.id,
    rootId: j.rootId,
    parentId: j.parentId,
    retry:
      z.object({ retry: retryPolicy.optional() }).parse(j.policy).retry ??
      retryPolicy.parse({}),
    queueId: j.queueId,
    type: j.handler,
    state: j.state,
    version: String(j.version),
    priority: j.priority,
    attemptCount: j.attemptCount,
    maxAttempts: j.maxAttempts,
    dueAt: j.dueAt.toISOString(),
    createdAt: j.createdAt.toISOString(),
    finishedAt: j.finishedAt?.toISOString() ?? null,
    deadline: j.leaseUntil?.toISOString() ?? null,
    errorCode: j.errorCode,
    timeoutMs: z.object({ timeoutMs: timeout }).parse(j.policy).timeoutMs,
  };
}
