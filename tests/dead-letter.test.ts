import { expect, it } from "vitest";
import { randomUUID } from "node:crypto";
import {
  bulkCommand,
  redact,
  sanitizedStack,
} from "../src/domain/dead-letter.ts";
import { readConfig } from "../src/config/env.ts";
it("drops diagnostic secrets including arbitrary payload keys and stack paths", () => {
  const result = redact({
    to: "private",
    private: { password: "secret" },
    values: ["secret"],
  });
  expect(result).toEqual({
    fields: { to: "[REDACTED]", values: "[REDACTED]" },
    otherFieldCount: 1,
  });
  expect(
    sanitizedStack("Error: secret\n    at secret (/private/a.ts:23:8)\nsecret"),
  ).toEqual(["at [redacted]:23:8"]);
});
it("bounds bulk replay and retention configuration", () => {
  const id = randomUUID();
  const items = [
    { id, version: "1" },
    { id: id.toUpperCase(), version: "1" },
  ];
  expect(() => bulkCommand(2).parse({ reason: "duplicate", items })).toThrow();
  expect(() =>
    bulkCommand(1).parse({
      reason: "over limit",
      items: [items[0], { id: randomUUID(), version: "1" }],
    }),
  ).toThrow();
  for (const env of [{ DLQ_BULK_LIMIT: "101" }, { DLQ_RETENTION_DAYS: "0" }])
    expect(() => readConfig(env)).toThrow();
});
