import { expect, it } from "vitest";
import { readConfig } from "../src/config/env.ts";
it("defaults and coerces environment values", () => {
  expect(readConfig({})).toMatchObject({
    PORT: 3000,
    CORS_ORIGINS: [],
    SHUTDOWN_TIMEOUT_MS: 10000,
  });
  expect(
    readConfig({
      PORT: "8080",
      CORS_ORIGINS: "http://localhost:3000, https://example.com",
    }),
  ).toMatchObject({
    PORT: 8080,
    CORS_ORIGINS: ["http://localhost:3000", "https://example.com"],
  });
});
it.each([
  { PORT: "65536" },
  { PORT: "1.2" },
  { LOG_LEVEL: "verbose" },
  { NODE_ENV: "local" },
  { SHUTDOWN_TIMEOUT_MS: "0" },
  { CORS_ORIGINS: "*" },
  { CORS_ORIGINS: "https://example.org/path" },
])("rejects %o", (env) => {
  expect(() => readConfig(env)).toThrow("Invalid configuration");
});
