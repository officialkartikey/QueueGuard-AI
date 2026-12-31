import { circuit } from "./circuit.ts";
import { setTimeout as wait } from "node:timers/promises";
import { z } from "zod";
import type { Failure } from "./retry.ts";

export class HandlerError extends Error {
  readonly code: Failure["errorCode"];
  constructor(code: Failure["errorCode"]) {
    super(code);
    this.code = code;
  }
}
type Context = { signal: AbortSignal; rootId: string };
type Handler = (
  payload: unknown,
  context: Context,
) => Promise<Record<string, string | number>>;
const duration = z.int().min(0).max(30000).default(100);
const values = z.strictObject({
  values: z.array(z.number().min(-1e9).max(1e9)).min(1).max(4096),
});
export function registry(receiver?: string) {
  const guard = circuit();
  const handlers = new Map<string, Handler>([
    [
      "demo.email",
      async (payload, { signal }) => {
        const { durationMs } = z
          .strictObject({ to: z.email().max(254), durationMs: duration })
          .parse(payload);
        await wait(durationMs, undefined, { signal });
        return { simulation: "email" };
      },
    ],
    [
      "demo.image",
      async (payload, { signal }) => {
        const { durationMs, width, height } = z
          .strictObject({
            width: z.int().positive().max(8192),
            height: z.int().positive().max(8192),
            durationMs: duration,
          })
          .parse(payload);
        await wait(durationMs, undefined, { signal });
        return { simulation: "image", pixels: width * height };
      },
    ],
    [
      "data.process",
      async (payload) => {
        const numbers = values.parse(payload).values;
        return {
          sum: numbers.reduce((a, b) => a + b, 0),
          count: numbers.length,
        };
      },
    ],
    [
      "report.generate",
      async (payload) => {
        const numbers = values.parse(payload).values;
        return {
          report:
            "count,min,max,mean\n" +
            [
              numbers.length,
              Math.min(...numbers),
              Math.max(...numbers),
              numbers.reduce((a, b) => a + b, 0) / numbers.length,
            ].join(","),
        };
      },
    ],
    [
      "webhook.deliver",
      async (payload, { signal, rootId }) => {
        const body = z
          .strictObject({
            event: z.string().regex(/^[a-zA-Z0-9_.-]{1,64}$/),
            message: z.string().max(1024),
          })
          .parse(payload);
        if (!receiver) throw new HandlerError("PERMANENT");
        return guard(
          async () => {
            const requestSignal = AbortSignal.any([
              signal,
              AbortSignal.timeout(10000),
            ]);
            const response = await fetch(receiver, {
              method: "POST",
              redirect: "manual",
              signal: requestSignal,
              headers: {
                "Content-Type": "application/json",
                "Idempotency-Key": rootId,
              },
              body: JSON.stringify(body),
            });
            await response.body?.cancel().catch(() => undefined);
            if (!response.ok)
              throw new HandlerError(
                response.status === 429
                  ? "RATE_LIMITED"
                  : response.status === 408
                    ? "NETWORK_TIMEOUT"
                    : response.status >= 500
                      ? "DEPENDENCY_UNAVAILABLE"
                      : "PERMANENT",
              );
            return { status: response.status };
          },
          (error) =>
            !(error instanceof HandlerError && error.code === "PERMANENT"),
        ).catch((error) => {
          if (error instanceof Error && error.name === "TimeoutError")
            throw new HandlerError("NETWORK_TIMEOUT");
          throw error;
        });
      },
    ],
  ]);
  return async (type: string, payload: unknown, ctx: Context) => {
    ctx.signal.throwIfAborted();
    const handler = handlers.get(type);
    if (!handler) throw new HandlerError("VALIDATION");
    return handler(payload, ctx);
  };
}
