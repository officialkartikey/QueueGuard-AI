import { z } from "zod";
import { RecoveryStatus } from "@prisma/client";
import { name } from "./queue.ts";
import type { Failure } from "./retry.ts";
const messages: Record<Failure["errorCode"], string> = {
  NETWORK_TIMEOUT: "Network request timed out",
  DEPENDENCY_UNAVAILABLE: "Dependency unavailable",
  RATE_LIMITED: "Dependency rate limit reached",
  TIMEOUT: "Execution deadline or lease expired",
  VALIDATION: "Unknown handler or invalid input",
  PERMANENT: "Non-retryable handler failure",
};
// Keep source locations only. Never retain paths, method names or exception text.
export function sanitizedStack(stack?: string) {
  return (stack ?? "")
    .split("\n")
    .filter((line) => /^\s*at /.test(line))
    .flatMap((line) => {
      const match = line.match(/:(\d{1,7}):(\d{1,5})\)?\s*$/);
      return match ? ["at [redacted]:" + match[1] + ":" + match[2]] : [];
    })
    .slice(0, 8);
}
export function diagnostic(error: Pick<Failure, "errorCode" | "stack">) {
  return {
    message: messages[error.errorCode],
    stack: sanitizedStack(error.stack),
  };
}
// Unknown schemas may carry secrets even in field names.
export function redact(payload: unknown) {
  const keys =
    payload && typeof payload === "object" ? Object.keys(payload) : [];
  const fields = keys.filter((key) =>
    [
      "to",
      "width",
      "height",
      "durationMs",
      "values",
      "event",
      "message",
    ].includes(key),
  );
  return {
    fields: Object.fromEntries(fields.map((k) => [k, "[REDACTED]"])),
    otherFieldCount: keys.length - fields.length,
  };
}
export const command = z.strictObject({
  version: z.string().regex(/^[1-9]\d{0,18}$/),
  reason: z.string().trim().min(1).max(500),
});
export const filters = z.strictObject({
  queue: name.optional(),
  status: z.enum(RecoveryStatus).optional(),
  errorCode: z
    .string()
    .regex(/^[A-Z_]{1,64}$/)
    .optional(),
  fingerprint: z
    .string()
    .regex(/^[0-9a-f]{64}$/)
    .optional(),
  jobId: z.uuid().optional(),
  from: z.iso.datetime().optional(),
  to: z.iso.datetime().optional(),
  scope: z.enum(["active", "archived", "all"]).default("active"),
  limit: z.coerce.number().int().min(1).max(100).default(25),
});
export const listQuery = filters.extend({ cursor: z.uuid().optional() });
export const groupQuery = filters.extend({
  cursor: z
    .string()
    .regex(/^[0-9a-f]{64}$/)
    .optional(),
});
export const bulkCommand = (limit: number) =>
  z.strictObject({
    reason: command.shape.reason,
    items: z
      .array(
        z.strictObject({
          id: z.uuid().transform((s) => s.toLowerCase()),
          version: command.shape.version,
        }),
      )
      .min(1)
      .max(limit)
      .refine((items) => new Set(items.map((i) => i.id)).size === items.length),
  });
