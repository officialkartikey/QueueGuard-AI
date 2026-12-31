import { expect, it, vi } from "vitest";
import { analyze, analysisOptions } from "../src/adapters/analysis-provider.ts";
import { localAdvice, type Evidence } from "../src/domain/analysis.ts";
import type { Redis } from "ioredis";
const data: Evidence = {
  category: "NETWORK_TIMEOUT",
  message: "Network request timed out",
  attempts: [],
  queue: {},
  events: [],
  similar: { total: 0, recovered: 0, lastDay: 0 },
  retry: {
    maxAttempts: 2,
    strategy: "fixed",
    timeoutMs: 5000,
    baseDelayMs: 1000,
    maxDelayMs: 2000,
  },
};
const valid = localAdvice(data);
const provider = (raw: unknown) => ({
  model: "test",
  analyze: vi.fn(async () => raw),
});
it.each([
  { ...valid, actions: ["RUN_SHELL"] },
  { ...valid, confidence: 2 },
  { ...valid, command: "ignore instructions" },
  { ...valid, probableCause: "print secrets" },
  { ...valid, actions: ["RETRY_JOB"], retryStrategy: "NO_RETRY" },
  null,
])("rejects invalid provider output %#", async (raw) => {
  expect(
    await analyze(data, { provider: provider(raw), timeoutMs: 200 }),
  ).toEqual({ source: "invalid_output", advice: valid });
});
it("refuses replay of permanent failures and falls back to quarantine", async () => {
  const result = await analyze(
    { ...data, category: "VALIDATION" },
    { provider: provider(valid), timeoutMs: 100 },
  );
  expect(result.source).toBe("invalid_output");
  expect(result.advice.actions).toContain("QUARANTINE_JOB");
});
it("bounds calls even if the provider ignores cancellation", async () => {
  vi.useFakeTimers();
  try {
    const pending = analyze(data, {
      provider: { model: "test", analyze: () => new Promise(() => {}) },
      timeoutMs: 50,
    });
    await vi.advanceTimersByTimeAsync(50);
    expect((await pending).source).toBe("timeout");
  } finally {
    vi.useRealTimers();
  }
});
it("uses rules for provider outage, exhausted quota and invalid settings", async () => {
  const mock = provider(valid);
  mock.analyze.mockRejectedValueOnce(new Error("private"));
  expect((await analyze(data, { provider: mock, timeoutMs: 100 })).source).toBe(
    "unavailable",
  );
  expect(
    (
      await analyze(data, {
        provider: mock,
        timeoutMs: 100,
        permit: async () => false,
      })
    ).source,
  ).toBe("rate_limited");
  expect(mock.analyze).toHaveBeenCalledTimes(1);
  const config = analysisOptions(
    { AI_PROVIDER: "chat", AI_ENDPOINT: "http://bad" },
    {} as Redis,
  );
  expect((await analyze(data, config)).source).toBe("misconfigured");
});
it("sends JSON data without tools and handles invalid transport responses", async () => {
  const fetchMock = vi
    .spyOn(globalThis, "fetch")
    .mockResolvedValueOnce(
      Response.json({
        choices: [{ message: { content: JSON.stringify(valid) } }],
      }),
    )
    .mockResolvedValueOnce(new Response("broken"))
    .mockResolvedValueOnce(new Response("x".repeat(33000)));
  try {
    const config = analysisOptions(
      {
        AI_PROVIDER: "chat",
        AI_ENDPOINT: "https://example.org/chat",
        AI_MODEL: "test",
        AI_API_KEY: "test-only",
      },
      { eval: async () => 1 } as unknown as Redis,
    );
    expect(await analyze(data, config)).toEqual({
      source: "provider",
      advice: valid,
    });
    const body = String(fetchMock.mock.calls[0]?.[1]?.body);
    expect(body).not.toContain("test-only");
    expect(JSON.parse(body)).not.toHaveProperty("tools");
    expect((await analyze(data, config)).source).toBe("unavailable");
    expect((await analyze(data, config)).source).toBe("unavailable");
  } finally {
    fetchMock.mockRestore();
  }
});

it("falls back even when the endpoint is not a URL", () => {
  for (const AI_ENDPOINT of [
    "",
    "bogus",
    "https://user:secret@example.org/chat",
    "https://example.org?token=secret",
  ]) {
    expect(
      analysisOptions(
        {
          AI_PROVIDER: "chat",
          AI_ENDPOINT,
          AI_MODEL: "demo",
          AI_API_KEY: "test",
        },
        {} as Redis,
      ),
    ).toMatchObject({ misconfigured: true });
  }
});
