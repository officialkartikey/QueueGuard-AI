# Phase 0 API contracts

## Phase 2 readiness

GET /readyz requires both PostgreSQL table access and Redis PONG. It returns 503 NOT_READY on dependency failure, probe timeout or drain while reachable. GET /health and /livez remain process-only probes. Responses never contain connection strings or raw database errors. No persistence routes are public.

## HTTP response format

Public GET /health and /livez return 200 with {"success":true,"data":{"status":"ok"},"requestId":"example"}. GET /readyz returns the same envelope with status ready while accepting work. During drain the readiness handler returns 503 NOT_READY if reached before disconnection.

Errors use {"success":false,"error":{"code":"NOT_FOUND","message":"Route not found","requestId":"example"}}. Unknown routes return 404, malformed JSON 400, oversized JSON 413, unsupported encoding 415 and unexpected errors 500. X-Request-ID accepts 1-64 ASCII letters, digits, underscores or hyphens, otherwise the server generates a UUID. Treat IDs as untrusted correlation hints. Cross-origin reads require an exact configured origin.

## Future contracts

Proposed only. JSON over HTTPS under /v1 except probes. Bearer authentication and tenant membership required. Roles below are explicit grants. UUID identifiers, UTC ISO timestamps, decimal string versions, strict Zod objects, 64 KiB request limit. Dates and limits must fit queue policy.

| Method and path | Role and input | Success |
|---|---|---|
| POST /jobs | producer, queue name, type, payload, optional runAt | 202 {id,state,version,createdAt} and Location |
| GET /jobs/:id | reader, job ID | 200 job summary plus attempts, sanitized result and error code |
| GET /jobs | reader, optional queue, state, cursor, limit | 200 page of summaries |
| POST /jobs/:id/cancel | operator, version and reason | 200 updated summary, 409 if running or terminal |
| GET /dead-letters | operator, queue and pagination optional | 200 page of dead summaries with reasons |
| GET /dead-letters/:id/analysis | operator, dead ID | 200 {status,recommendation} with nullable advice, 404 if absent |
| POST /dead-letters/:id/replay | operator, version and reason | 202 child summary, 409 if unsafe or already replayed |
| GET /metrics | reader, queue and UTC from/to within 24 hours | 200 {asOf,counts,latencyHistogram,live} with nullable live gauges |
| GET /livez | public, no input | 200 if process responsive |
| GET /readyz | public, no input | 200 if API initialized and database reachable, otherwise 503 |

Summary fields are id, queue, type, state, version, attemptCount, dueAt, createdAt and parentId. Pages contain items and nextCursor. Use opaque filter-bound descending (createdAt,id) pagination, default 25 and maximum 100. Reasons are 1?500 characters. All POSTs require Idempotency-Key (1?128 printable non-space ASCII characters). Retry identical input with the same key on timeout, 429 or 503 using jitter and Retry-After where present. Replays of successful requests return the original status and body.

Errors use {error:{code,message,requestId,fields?}}. Return 400 malformed input, 401 invalid identity, 403 missing role, 404 absent or foreign resource, 409 stale version, invalid transition or key conflict, 413 oversized body, 422 invalid job schema, 429 quota, 503 dependency failure or 500 unexpected failure.

Socket.IO /events namespace uses handshake auth token and reader grant. Server selects tenant room, checks revocation periodically and disconnects on expiry. job.changed carries {eventId,jobId,version,state,occurredAt}. Ignore older or duplicate versions, refetch REST state on gaps and reconnect. No command events.
