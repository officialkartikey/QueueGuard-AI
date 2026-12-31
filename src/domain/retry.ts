import { z } from "zod";
const delay = z.int().min(1).max(86400000);
export const retryPolicy = z.strictObject({
  strategy: z.enum(["fixed", "exponential"]).default("exponential"),
  baseDelayMs: delay.default(1000),
  maxDelayMs: delay.default(60000),
  jitter: z.number().min(0).max(1).default(0.2),
});
export const failure = z
  .strictObject({
    token: z.uuid(),
    stack: z.string().max(8192).optional(),
    errorCode: z.enum([
      "NETWORK_TIMEOUT",
      "DEPENDENCY_UNAVAILABLE",
      "RATE_LIMITED",
      "TIMEOUT",
      "VALIDATION",
      "PERMANENT",
    ]),
    retryAfterMs: delay.optional(),
  })
  .refine(
    (v) => v.retryAfterMs === undefined || v.errorCode === "RATE_LIMITED",
  );
export type Failure = z.infer<typeof failure>;
export function retryDelay(
  policy: z.infer<typeof retryPolicy>,
  attempt: number,
  limit: number,
  error: Omit<Failure, "token">,
  random = Math.random,
) {
  if (
    attempt >= limit ||
    error.errorCode === "VALIDATION" ||
    error.errorCode === "PERMANENT"
  )
    return null;
  const factor = policy.strategy === "fixed" ? 1 : 2 ** (attempt - 1);
  const cap = Math.min(policy.maxDelayMs, policy.baseDelayMs * factor);
  return Math.min(
    policy.maxDelayMs,
    Math.max(
      error.retryAfterMs ?? 0,
      Math.ceil(cap * (1 - policy.jitter * random())),
    ),
  );
}
