import { expect, it } from "vitest";
import { retryPolicy, retryDelay, failure } from "../src/domain/retry.ts";
it("caps exponential growth and applies bounded jitter and rate hints", () => {
  const p = retryPolicy.parse({ maxDelayMs: 3000 });
  const e = { errorCode: "NETWORK_TIMEOUT" } as const;
  expect([1, 2, 3, 4].map((n) => retryDelay(p, n, 4, e, () => 0.5))).toEqual([
    900,
    1800,
    2700,
    null,
  ]);
  expect(retryDelay({ ...p, strategy: "fixed", jitter: 0 }, 3, 4, e)).toBe(
    1000,
  );
  for (const ms of [2200, 4000])
    expect(
      retryDelay(p, 1, 4, { errorCode: "RATE_LIMITED", retryAfterMs: ms }),
    ).toBe(Math.min(ms, 3000));
  expect(retryDelay(p, 1, 4, { errorCode: "PERMANENT" })).toBeNull();
  for (const input of [
    { jitter: 2 },
    { baseDelayMs: 0 },
    { maxDelayMs: 86400001 },
    { strategy: "linear" },
  ])
    expect(retryPolicy.safeParse(input).success).toBe(false);
  expect(
    failure.safeParse({
      token: crypto.randomUUID(),
      errorCode: "VALIDATION",
      retryAfterMs: 5,
    }).success,
  ).toBe(false);
});
