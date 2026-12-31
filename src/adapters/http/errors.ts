import { ZodError } from "zod";
import { Prisma } from "@prisma/client";
import type { ErrorRequestHandler } from "express";
import type { Logger } from "pino";
export class AppError extends Error {
  readonly status: number;
  readonly code: string;
  constructor(status: number, code: string, message: string) {
    super(message);
    this.status = status;
    this.code = code;
  }
}
export class NotFoundError extends AppError {
  constructor() {
    super(404, "NOT_FOUND", "Route not found");
  }
}
export class NotReadyError extends AppError {
  constructor() {
    super(503, "NOT_READY", "Service unavailable");
  }
}
function normalize(err: unknown) {
  if (err instanceof ZodError)
    return new AppError(400, "INVALID_INPUT", "Invalid request");
  if (err instanceof Prisma.PrismaClientInitializationError)
    return new NotReadyError();
  if (err instanceof Prisma.PrismaClientKnownRequestError) {
    if (err.code === "P2002")
      return new AppError(409, "CONFLICT", "Already exists");
    if (
      ["P1001", "P1002", "P1008", "P1017", "P2024", "P2028", "P2034"].includes(
        err.code,
      )
    )
      return new NotReadyError();
  }
  if (err instanceof AppError) return err;
  if (err instanceof Error && "type" in err) {
    switch (err.type) {
      case "entity.parse.failed":
        return new AppError(400, "INVALID_JSON", "Malformed JSON");
      case "entity.too.large":
        return new AppError(413, "BODY_TOO_LARGE", "Request too large");
      case "encoding.unsupported":
      case "charset.unsupported":
        return new AppError(
          415,
          "UNSUPPORTED_ENCODING",
          "Unsupported encoding",
        );
    }
  }
  return new AppError(500, "INTERNAL_ERROR", "Internal server error");
}
export function handleErrors(logger: Logger): ErrorRequestHandler {
  return (err: unknown, _req, res, next) => {
    if (res.headersSent) return next(err);
    const { status, code, message } = normalize(err);
    if (status === 429 || status === 503) res.setHeader("Retry-After", "1");
    const requestId = res.getHeader("X-Request-ID");
    if (status === 500)
      logger.error(
        {
          requestId,
          code,
          errorType: err instanceof Error ? err.name : "Unknown",
        },
        "Request failed",
      );
    res
      .status(status)
      .json({ success: false, error: { code, message, requestId } });
  };
}
