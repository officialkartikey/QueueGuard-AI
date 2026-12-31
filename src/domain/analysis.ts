import { z } from "zod";
import type { Failure } from "./retry.ts";
export const action = z.enum([
  "RETRY_JOB",
  "INCREASE_BACKOFF",
  "REDUCE_CONCURRENCY",
  "QUARANTINE_JOB",
  "REQUEST_MANUAL_REVIEW",
]);
export type Action = z.infer<typeof action>;
const causes = {
  INPUT: "Input failed validation or the handler was unavailable.",
  PERMANENT: "The handler rejected the operation as non-retryable.",
  OVERLOAD: "Request volume may have exceeded a dependency quota.",
  CONNECTIVITY:
    "A slow or unreachable endpoint may have exceeded the network deadline.",
  OUTAGE: "A dependency may be unavailable or returning temporary failures.",
  WORKER_LOSS: "A worker stopped or failed to renew its lease.",
  DEADLINE: "Work may exceed the configured execution deadline.",
};
const cause = z.enum(Object.keys(causes) as (keyof typeof causes)[]);
export const advice = z
  .strictObject({
    classification: z.enum([
      "TRANSIENT",
      "RATE_LIMIT",
      "TERMINAL",
      "EXECUTION",
    ]),
    probableCause: cause,
    actions: z
      .array(action)
      .min(1)
      .max(5)
      .refine((a) => new Set(a).size === a.length),
    retryStrategy: z.enum(["NO_RETRY", "KEEP", "EXPONENTIAL"]),
    confidence: z.number().min(0).max(1),
  })
  .superRefine((value, ctx) => {
    const retry = value.actions.includes("RETRY_JOB");
    const slower = value.actions.includes("INCREASE_BACKOFF");
    if (
      (value.retryStrategy === "NO_RETRY") !== (!retry && !slower) ||
      (slower && value.retryStrategy !== "EXPONENTIAL") ||
      (value.retryStrategy === "EXPONENTIAL" && !slower) ||
      (value.classification === "TERMINAL" && (retry || slower))
    )
      ctx.addIssue({ code: "custom", message: "Inconsistent retry policy" });
  });
export type Advice = z.infer<typeof advice>;
export type Evidence = {
  category: Failure["errorCode"];
  message: string;
  attempts: {
    number: number;
    outcome: string;
    code: string | null;
    elapsedMs: number;
    worker: "stopped" | "recent" | "stale";
  }[];
  events: { state: string; offsetMs: number }[];
  queue: Record<string, number>;
  similar: { total: number; recovered: number; lastDay: number };
  retry: {
    baseDelayMs: number;
    maxDelayMs: number;
    strategy: string;
    maxAttempts: number;
    timeoutMs: number;
  };
};
export function explain(a: Advice) {
  return causes[a.probableCause];
}
export function validateAdvice(raw: unknown, data: Evidence) {
  const parsed = advice.parse(raw);
  if (
    ["VALIDATION", "PERMANENT"].includes(data.category) &&
    (parsed.classification !== "TERMINAL" ||
      parsed.retryStrategy !== "NO_RETRY")
  )
    throw new Error("Unsafe retry");
  return parsed;
}
export function localAdvice(data: Evidence): Advice {
  const category = data.category;
  const review = "REQUEST_MANUAL_REVIEW";
  if (category === "VALIDATION" || category === "PERMANENT")
    return {
      classification: "TERMINAL",
      probableCause: category === "VALIDATION" ? "INPUT" : "PERMANENT",
      actions: ["QUARANTINE_JOB", review],
      retryStrategy: "NO_RETRY",
      confidence: 0.95,
    };
  if (category === "RATE_LIMITED")
    return {
      classification: "RATE_LIMIT",
      probableCause: "OVERLOAD",
      actions: ["INCREASE_BACKOFF", "REDUCE_CONCURRENCY", review],
      retryStrategy: "EXPONENTIAL",
      confidence: 0.9,
    };
  if (category === "TIMEOUT") {
    const lost = data.attempts.at(-1)?.worker === "stopped";
    return {
      classification: "EXECUTION",
      probableCause: lost ? "WORKER_LOSS" : "DEADLINE",
      actions: lost ? ["RETRY_JOB", review] : [review],
      retryStrategy: lost ? "KEEP" : "NO_RETRY",
      confidence: lost ? 0.75 : 0.5,
    };
  }
  const repeated = data.similar.lastDay >= 3;
  return {
    classification: "TRANSIENT",
    probableCause: category === "NETWORK_TIMEOUT" ? "CONNECTIVITY" : "OUTAGE",
    actions: repeated ? ["INCREASE_BACKOFF", review] : ["RETRY_JOB", review],
    retryStrategy: repeated ? "EXPONENTIAL" : "KEEP",
    confidence: 0.65,
  };
}
export const decision = z.strictObject({
  action,
  reason: z.string().trim().min(1).max(500),
});
export const reasonOnly = decision.pick({ reason: true });
export const completion = reasonOnly.extend({
  outcome: z.enum(["completed", "failed"]),
});
