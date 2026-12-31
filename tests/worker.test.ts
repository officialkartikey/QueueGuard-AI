import { expect, it, vi } from "vitest";
import { randomUUID } from "node:crypto";
import { registry } from "../src/domain/handlers.ts";
import { workerConfig } from "../src/config/worker.ts";
const ctx = { rootId: randomUUID(), signal: new AbortController().signal };
it("bounds worker inputs", () => {
  for (const WORKER_CONCURRENCY of ["0", "33", "1.1"])
    expect(() => workerConfig({ WORKER_CONCURRENCY })).toThrow();
  for (const WORKER_WEBHOOK_URL of [
    "http://example.org",
    "https://user@example.org",
  ])
    expect(() => workerConfig({ WORKER_WEBHOOK_URL })).toThrow();
});
it("runs only registered handlers with validated data", async () => {
  const run = registry();
  await expect(run("constructor", {}, ctx)).rejects.toMatchObject({
    code: "VALIDATION",
  });
  await expect(
    run("demo.email", { to: "demo@example.org", durationMs: 0 }, ctx),
  ).resolves.toEqual({ simulation: "email" });
  await expect(
    run("demo.image", { width: 2, height: 3, durationMs: 0 }, ctx),
  ).resolves.toMatchObject({ pixels: 6 });
  await expect(run("data.process", { values: [1, 2] }, ctx)).resolves.toEqual({
    count: 2,
    sum: 3,
  });
  await expect(
    run("report.generate", { values: [1, 3] }, ctx),
  ).resolves.toEqual({ report: "count,min,max,mean\n2,1,3,2" });
  await expect(
    run("data.process", { values: [1], script: "ignored" }, ctx),
  ).rejects.toThrow();
});
it("restricts webhook targets and passes stable idempotency keys", async () => {
  const url = "https://example.org/hook";
  const payload = { event: "sample", message: "test" };
  const request = vi
    .spyOn(globalThis, "fetch")
    .mockResolvedValueOnce(new Response(null, { status: 302 }))
    .mockResolvedValueOnce(new Response(null, { status: 429 }))
    .mockResolvedValueOnce(new Response(null, { status: 204 }));
  try {
    await expect(
      registry()("webhook.deliver", payload, ctx),
    ).rejects.toMatchObject({ code: "PERMANENT" });
    const run = registry(url);
    await expect(
      run("webhook.deliver", { ...payload, url }, ctx),
    ).rejects.toThrow();
    expect(request).not.toHaveBeenCalled();
    for (const code of ["PERMANENT", "RATE_LIMITED"])
      await expect(run("webhook.deliver", payload, ctx)).rejects.toMatchObject({
        code,
      });
    await expect(run("webhook.deliver", payload, ctx)).resolves.toEqual({
      status: 204,
    });
    expect(request).toHaveBeenCalledWith(
      url,
      expect.objectContaining({
        redirect: "manual",
        headers: expect.objectContaining({ "Idempotency-Key": ctx.rootId }),
      }),
    );
  } finally {
    request.mockRestore();
  }
});
