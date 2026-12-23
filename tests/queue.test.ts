import { it, expect } from "vitest";
import {
  requireTransition,
  submission,
  fingerprint,
} from "../src/domain/queue.ts";
it("guards lifecycle edges", () => {
  requireTransition("scheduled", "queued");
  requireTransition("running", "retry_wait");
  for (const state of ["succeeded", "cancelled", "dead", "running"] as const)
    expect(() => requireTransition(state, "cancelled")).toThrow();
  expect(() => requireTransition("queued", "succeeded")).toThrow();
});
it("normalizes object order while preserving array order", () => {
  expect(fingerprint({ a: 1, b: { c: 2, d: 3 } })).toBe(
    fingerprint({ b: { d: 3, c: 2 }, a: 1 }),
  );
  expect(fingerprint([1, 2])).not.toBe(fingerprint([2, 1]));
});
it("validates limits", () => {
  const input = { queue: "q", type: "task", payload: {} };
  expect(submission.parse(input).timeoutMs).toBe(300000);
  for (const fields of [
    { priority: 1001 },
    { timeoutMs: 0 },
    { maxAttempts: 21 },
    { runAt: "yesterday" },
  ])
    expect(() => submission.parse({ ...input, ...fields })).toThrow();
});
