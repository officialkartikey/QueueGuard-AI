# QueueGuard API

## Phase 8 reliability

No fault-injection endpoints are exposed. QUEUE_MAX_ACTIVE is a positive integer up to 1000000, default 10000. Submission and direct replay at capacity return 429 QUEUE_FULL. An over-capacity bulk replay rolls back the whole batch. An approved action that fails the capacity guard is recorded as blocked and returns 409. The API supplies Retry-After of one second for 429 and 503. Use capped exponential backoff with jitter and a finite caller deadline. Repeat an uncertain submission with its original Idempotency-Key and body. Recheck history for commands lacking idempotency keys.

Redis unavailability prevents new claims and can fail readiness. SQL-backed accepted work and settlements can still commit when reachable. A lost claim response cannot safely be reconstructed from the queue. Wait for expiry and recovery. The same token can safely repeat an accepted settlement. External consumers must deduplicate business effects using rootId and a stable operation name.

## Phase 7 failure analysis and operator recovery

All paths use /v1 and require an operator credential in the same tenant. Keep operator credentials with human reviewers. Give unattended workers only the worker role. Each analysis is explicitly requested. Use the DLQ record ID from GET /dead-letters.

| Method | Path | Body and result |
|---|---|---|
| POST | /dead-letters/:id/analysis | Empty JSON object. Returns 201 and a fresh pending recommendation. No custom prompt or model parameters. |
| GET | /dead-letters/:id/analysis | Returns 200 with items newest first, nextCursor, decision audit and linked child state. Optional limit 1-100 (default 25) and UUID cursor. |
| POST | /recommendations/:id/approve | {"action":"RETRY_JOB","reason":"Dependency healthy"} selects one offered action. Approval alone changes no queue state. |
| POST | /recommendations/:id/reject | {"reason":"Ambiguous delivery"} rejects pending advice permanently. |
| POST | /recommendations/:id/execute | {"reason":"Verified upstream"} applies the stored approval once. Action overrides are rejected. |
| POST | /recommendations/:id/complete | {"outcome":"completed","reason":"Verified by operator"} records a manual outcome. Also accepts failed. |

Reasons must be 1-500 trimmed characters. Keep secrets out of audit reasons. Decision endpoints return 200. Invalid bodies return 400, missing credentials 401, insufficient roles 403, foreign IDs 404 and out-of-order requests or blocked actions 409. Execution errors return 500. After a lost response read history to find the committed phase. A stale or unsafe queue action records blocked, requiring fresh analysis before another attempt.

| Approved action | Execution behavior |
|---|---|
| RETRY_JOB | Creates a queued child with inherited policy. |
| INCREASE_BACKOFF | Schedules a child after twice the smaller of the base delay and configured cap, bounded to one day. Switches only the child to exponential with that base and raises its cap if needed. Refuses if no increase is possible. |
| QUARANTINE_JOB | Applies the existing DLQ quarantine transition. |
| REDUCE_CONCURRENCY | Opens a manual task. A human changes WORKER_CONCURRENCY and restarts applicable workers if appropriate, then records the outcome. |
| REQUEST_MANUAL_REVIEW | Opens a manual task for investigation and explicit completion. |

Queued and scheduled phases describe dispatch. Read child.state for the eventual execution result. Manual tasks remain manual_pending until reported. A confidence score never grants approval. Existing direct operator DLQ controls remain independent.

## Phase 6 dead letters

All routes below are under /v1 and require a tenant operator. Failures are scoped by the authenticated key. Missing or foreign records return 404, malformed input returns 400, unauthorized access returns 401 or 403 and unsafe or stale operations return 409. DLQ version is a decimal string separate from the job version.

| Method | Route | Response |
|---|---|---|
| GET | /dead-letters | 200 newest first, items and nextCursor |
| GET | /dead-letters/groups | 200 groups by fingerprint with count, lastFailure and nextCursor |
| GET | /dead-letters/:id | 200 failure, job summary, redacted payload, error, attempts with worker names and timestamps, direct replay and operator audit |
| POST | /dead-letters/:id/quarantine | 200 pending to quarantined |
| POST | /dead-letters/:id/release | 200 quarantined to pending |
| POST | /dead-letters/:id/replay | 202 child summary |
| POST | /dead-letters/bulk-replay | 202 items containing child summaries in input order |

Both collection routes accept queue, jobId, errorCode, fingerprint, status, from (inclusive UTC), to (exclusive UTC), scope (active by default, archived or all), limit (1-100, default 25) and cursor. Reuse nextCursor with the same filters. List cursors are record UUIDs and group cursors are fingerprints. Status is pending, quarantined, replayed, recovered, replay_failed or cancelled. Archived is an independent time-based flag.

Single actions take {"version":"1","reason":"provider restored"}. Bulk takes {"items":[{"id":"<DLQ UUID>","version":"1"}],"reason":"provider restored"}. Reasons are trimmed, 1-500 characters and visible to operators in the audit trail. Never include secrets. Duplicate IDs and oversized batches fail validation. Batch state changes commit together. An existing replay returns its current summary on repeat requests with the accepted version. The original /jobs/:id/retry takes a job ID and job version and applies the same safeguards. To retry a failed replay, inspect the child's DLQ record.

Worker /jobs/:id/fail also accepts optional stack up to 8192 characters. Only up to eight line and column locations survive. Messages come from a controlled error catalog. Missing diagnostic frames, including lease expiry, appear as an empty array.

## Phase 4 distributed workers

Use POST /v1/jobs on a dedicated worker queue. No new HTTP routes are required. Existing HTTP claim clients keep their original full timeout. For standalone workers the job summary deadline shows current lease expiry and GET /v1/jobs/:id/attempts shows the immutable execution deadline. Success event data includes result. Worker UUIDs appear in attempt history.

| Type | Strict payload | Behavior |
|---|---|---|
| demo.email | {"to":"demo@example.org","durationMs":100} | Demonstration only, sends no mail |
| demo.image | {"width":640,"height":480,"durationMs":100} | Demonstration only, computes pixel count without opening files |
| data.process | {"values":[2,4]} | Sum and count |
| report.generate | {"values":[2,4]} | CSV with count, minimum, maximum and mean |
| webhook.deliver | {"event":"report.ready","message":"done"} | Actual HTTPS JSON POST to the configured receiver only |

Simulation duration is optional, 0-30000 ms, default 100. Dimensions are integers 1-8192. Supply 1-4096 finite numbers of magnitude at most 1e9. Webhook event accepts 1-64 letters, digits, dots, underscores or hyphens and message accepts up to 1024 characters. Configure WORKER_WEBHOOK_URL only for a trusted receiver with appropriate network egress restrictions. Empty disables delivery and yields PERMANENT. Redirects are rejected. HTTP 408, 429 and 5xx are retryable. Invalid payloads, extra keys and unregistered types yield VALIDATION during execution.

## Phase 5 automatic retries

Under /v1, POST /jobs accepts maxAttempts (1-20 including initial execution, default 5) and optional retry object {"strategy":"exponential","baseDelayMs":1000,"maxDelayMs":60000,"jitter":0.2} showing defaults. Strategy also accepts fixed. Both delays are integer milliseconds 1-86400000. Jitter is 0-1, zero disables it. Summaries expose retry, rootId and parentId.

- Worker POST /jobs/:id/fail with {"token":"<claim UUID>","errorCode":"NETWORK_TIMEOUT"} returns 200 and current summary. Use the claiming key. NETWORK_TIMEOUT, DEPENDENCY_UNAVAILABLE, RATE_LIMITED and TIMEOUT retry until exhausted. Only RATE_LIMITED accepts retryAfterMs (same delay range). VALIDATION and PERMANENT go straight to dead. Unknown codes or extra fields return 400. Repeating an accepted token and code returns current state without rescheduling. Wrong owner, conflicting outcome or expired lease returns 409.
- Reader GET /jobs/:id/attempts returns all attempts for that job in number order, including workerId, createdAt, deadline, endedAt, outcome and errorCode. Tokens are excluded.
- Operator POST /jobs/:id/retry with {"version":"3","reason":"dependency repaired"} returns 202 with the queued child or the existing child's current summary. Requires the dead parent's current version. Each parent permits one child. The child inherits payload, handler, queue, priority and policy with a fresh budget. Use its ID for subsequent operations.
- Operator POST /jobs/:id/cancel accepts the same version and reason shape for scheduled, retry_wait and queued jobs. Running or stale requests conflict. Reasons must be 1-500 trimmed characters. These controls use tokens or versions, with no additional idempotency header.

## Phase 3 queue API

Use /v1 with Authorization bearer credentials. The server stores SHA-256 digests of random 32-byte base64url tokens, resolves tenant and role grants from enabled users and rejects expired or revoked keys. Use TLS in deployment. Each worker key identifies a worker. Keep tokens and payloads out of logs. There is no public key provisioning endpoint. The local helper is development-only.

All successful responses use {success:true,data,requestId}. Errors follow the HTTP format below. Invalid input returns 400, missing or invalid credentials 401, insufficient role 403, unknown resources 404, conflicts 409 and unavailable claims 503. JSON bodies have a 64 KiB limit.

| Method and route under /v1 | Grant | Input and response |
|---|---|---|
| POST /queues | operator | {name} returns 201 queue. Duplicate names conflict within a tenant. |
| GET /queues | reader | Page of queues |
| GET /queues/:id | reader | Queue details including paused |
| POST /queues/:id/pause or /resume | operator | Set pause flag. Submission continues. |
| GET /queues/:id/stats | reader | Exact database counts including zero for each job state |
| POST /jobs | producer | Idempotency-Key header required. Returns 202, Location and original job summary. |
| GET /jobs | reader | Page of summaries. Optional queue name and state filters. |
| GET /jobs/:id | reader | Current summary without payload or claim token |
| POST /jobs/:id/cancel | operator | {version,reason} with current decimal string version and 1 to 500 character reason |
| POST /queues/:id/claim | worker | Returns 200 with null when empty, paused or a race is lost. Otherwise returns running summary plus payload, token and deadline. |
| POST /jobs/:id/ack | worker | {token} for the same worker. Returns succeeded summary. Wrong or expired ownership conflicts. |

Only submission uses Idempotency-Key, 1 to 128 printable non-space ASCII characters. Retry the same input and key after an uncertain response. Never blindly retry a claim as an acknowledgement. Summary includes id, queueId, type, state, version, attemptCount, maxAttempts, priority, dueAt, createdAt, finishedAt, deadline, errorCode and timeoutMs. Both list endpoints accept limit (1 to 100, default 25) and cursor (last UUID). Pages contain items and nextCursor in ascending UUID order. Keep filters fixed between pages. Concurrent inserts may require a fresh scan.

Submission requires queue, type and JSON object payload. Names and types begin with an alphanumeric, underscore or hyphen and may also contain dots after the first character, maximum 128. Optional fields are priority (-1000 to 1000, higher first, default 0), runAt (UTC ISO datetime), timeoutMs (1000 to 3600000, default 300000) and maxAttempts (1 to 20, default 5). The API treats type as data. The consumer must validate its own handler payload before execution.

## Phase 2 readiness

GET /readyz requires both PostgreSQL table access and Redis PONG. It returns 503 NOT_READY on dependency failure, probe timeout or drain while reachable. GET /health and /livez remain process-only probes. Responses never contain connection strings or raw database errors. Queue routes require authentication.

## HTTP response format

Public GET /health and /livez return 200 with {"success":true,"data":{"status":"ok"},"requestId":"example"}. GET /readyz returns the same envelope with status ready while accepting work. During drain the readiness handler returns 503 NOT_READY if reached before disconnection.

Errors use {"success":false,"error":{"code":"NOT_FOUND","message":"Route not found","requestId":"example"}}. Unknown routes return 404, malformed JSON 400, oversized JSON 413, unsupported encoding 415 and unexpected errors 500. X-Request-ID accepts 1-64 ASCII letters, digits, underscores or hyphens, otherwise the server generates a UUID. Treat IDs as untrusted correlation hints. Cross-origin reads require an exact configured origin.

## Historical Phase 0 proposal (Phase 3 takes precedence)

Proposed only. JSON over HTTPS under /v1 except probes. Bearer authentication and tenant membership required. Roles below are explicit grants. UUID identifiers, UTC ISO timestamps, decimal string versions, strict Zod objects, 64 KiB request limit. Dates and limits must fit queue policy.

| Method and path | Role and input | Success |
|---|---|---|
| POST /jobs | producer, queue name, type, payload, optional runAt | 202 {id,state,version,createdAt} and Location |
| GET /jobs/:id | reader, job ID | 200 job summary plus attempts, sanitized result and error code |
| GET /jobs | reader, optional queue, state, cursor, limit | 200 page of summaries |
| POST /jobs/:id/cancel | operator, version and reason | 200 updated summary, 409 if running or terminal |
| GET /dead-letters | operator, queue and pagination optional | 200 page of dead summaries with reasons |
| GET /dead-letters/:id/analysis | operator, dead ID | 200 paginated recommendation history as described in Phase 7 |
| POST /dead-letters/:id/replay | operator, version and reason | 202 child summary, 409 if unsafe or already replayed |
| GET /metrics | reader, queue and UTC from/to within 24 hours | 200 {asOf,counts,latencyHistogram,live} with nullable live gauges |
| GET /livez | public, no input | 200 if process responsive |
| GET /readyz | public, no input | 200 if API initialized and database reachable, otherwise 503 |

Summary fields are id, queue, type, state, version, attemptCount, dueAt, createdAt and parentId. Pages contain items and nextCursor. Use opaque filter-bound descending (createdAt,id) pagination, default 25 and maximum 100. Reasons are 1?500 characters. All POSTs require Idempotency-Key (1?128 printable non-space ASCII characters). Retry identical input with the same key on timeout, 429 or 503 using jitter and Retry-After where present. Replays of successful requests return the original status and body.

Errors use {error:{code,message,requestId,fields?}}. Return 400 malformed input, 401 invalid identity, 403 missing role, 404 absent or foreign resource, 409 stale version, invalid transition or key conflict, 413 oversized body, 422 invalid job schema, 429 quota, 503 dependency failure or 500 unexpected failure.

Socket.IO /events namespace uses handshake auth token and reader grant. Server selects tenant room, checks revocation periodically and disconnects on expiry. job.changed carries {eventId,jobId,version,state,occurredAt}. Ignore older or duplicate versions, refetch REST state on gaps and reconnect. No command events.
