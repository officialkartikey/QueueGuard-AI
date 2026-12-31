import { analysisOptions, analyze } from "../src/adapters/analysis-provider.ts";
import type { Redis } from "ioredis";
import { it, expect, vi } from "vitest";
import { circuit, CircuitOpen } from "../src/domain/circuit.ts";
import { registry } from "../src/domain/handlers.ts";
import { randomUUID } from "node:crypto";
it("rejects during cooldown and admits one recovery probe", async () => {
  let time = 0;
  const guard = circuit(2, 100, () => time);
  const outage = async () => {
    throw new Error("down");
  };
  await expect(guard(outage)).rejects.toThrow("down");
  await expect(guard(outage)).rejects.toThrow("down");
  await expect(guard(outage)).rejects.toBeInstanceOf(CircuitOpen);
  time = 100;
  let release!: () => void;
  const probe = guard(
    () =>
      new Promise<void>((resolve) => {
        release = resolve;
      }),
  );
  await expect(guard(outage)).rejects.toBeInstanceOf(CircuitOpen);
  release();
  await probe;
  expect(await guard(async () => true)).toBe(true);
});
it("limits repeated webhook calls after a dependency outage", async () => {
  const run = registry("https://example.org/test");
  const remote = vi
    .spyOn(globalThis, "fetch")
    .mockRejectedValue(new Error("unavailable"));
  try {
    for (let i = 0; i < 6; i++)
      await expect(
        run(
          "webhook.deliver",
          { event: "test", message: "test" },
          { rootId: randomUUID(), signal: new AbortController().signal },
        ),
      ).rejects.toThrow();
    expect(remote).toHaveBeenCalledTimes(3);
  } finally {
    remote.mockRestore();
  }
});

it("falls back without contacting an unavailable analysis provider during cooldown", async () => {
  const options = analysisOptions(
    {
      AI_PROVIDER: "chat",
      AI_MODEL: "test",
      AI_ENDPOINT: "https://example.org/test",
      AI_API_KEY: "test",
    },
    { eval: async () => 1 } as unknown as Redis,
  );
  const remote = vi
    .spyOn(globalThis, "fetch")
    .mockRejectedValue(new Error("outage"));
  try {
    for (let n = 0; n < 5; n++) {
      const result = await analyze(
        {
          category: "TIMEOUT",
          message: "expired",
          attempts: [],
          events: [],
          queue: {},
          similar: { total: 0, recovered: 0, lastDay: 0 },
          retry: {
            baseDelayMs: 1000,
            maxDelayMs: 4000,
            strategy: "fixed",
            maxAttempts: 1,
            timeoutMs: 5000,
          },
        },
        options,
      );
      expect(result.source).toBe("unavailable");
    }
    expect(remote).toHaveBeenCalledTimes(3);
  } finally {
    remote.mockRestore();
  }
});
