import request from "supertest";
import { pino } from "pino";
import { it, expect } from "vitest";
import { createApp } from "../src/adapters/http/app.ts";
import { readConfig } from "../src/config/env.ts";

const config = readConfig({ CORS_ORIGINS: "https://example.com" });
const api = (ready = () => true) =>
  request(createApp(config, pino({ level: "silent" }), ready));
it.each([
  ["/health", "ok"],
  ["/livez", "ok"],
  ["/readyz", "ready"],
])("reports %s", async (path, status) => {
  const res = await api().get(path).set("X-Request-ID", "check-1").expect(200);
  expect(res.body).toEqual({
    success: true,
    data: { status },
    requestId: "check-1",
  });
  expect(res.headers["x-request-id"]).toBe("check-1");
  expect(res.headers["x-content-type-options"]).toBe("nosniff");
});
it("separates readiness from liveness", async () => {
  const client = api(() => false);
  await client.get("/health").expect(200);
  const res = await client.get("/readyz").expect(503);
  expect(res.body.error.code).toBe("NOT_READY");
});
it("limits browser origins", async () => {
  await api()
    .get("/health")
    .set("Origin", "https://example.com")
    .expect("Access-Control-Allow-Origin", "https://example.com");
  const res = await api().get("/health").set("Origin", "https://other.example");
  expect(res.headers["access-control-allow-origin"]).toBeUndefined();
});
it("correlates missing routes and replaces invalid IDs", async () => {
  const res = await api()
    .get("/missing")
    .set("X-Request-ID", "bad id")
    .expect(404);
  expect(res.body.error.requestId).toMatch(/^[0-9a-f-]{36}$/);
  expect(res.body).toEqual({
    success: false,
    error: {
      requestId: res.headers["x-request-id"],
      code: "NOT_FOUND",
      message: "Route not found",
    },
  });
});
it("hides internal details", async () => {
  const res = await api(() => {
    throw new Error("private");
  })
    .get("/readyz")
    .expect(500);
  expect(res.text).not.toContain("private");
  expect(res.body.error.code).toBe("INTERNAL_ERROR");
});
it("handles parser failures", async () => {
  await api().post("/").type("json").send("{").expect(400);
  await api()
    .post("/")
    .send({ large: "a".repeat(65536) })
    .expect(413);
});
