# Phase 0 decisions

## Phase 8 reliability

Removed the Redis ownership check after SQL admission. Redis may disappear between commit and response. The PostgreSQL lock and version predicate already select the winner and fence subsequent attempts. Separate maintenance loops prevent Redis timeouts from delaying durable expiry decisions. Active-count checks share ordered transaction locks so admission across replicas covers both submissions and replays. Registration and settlement retries have finite budgets. Outbox and reconnect loops are long-lived repair services with bounded work per pass. Abandoning durable repair at a fixed retry count could strand accepted jobs.

Use a PostgreSQL receipt for confirmed webhooks, plus receiver-side deduplication for the unavoidable gap before confirmation. A SQL transaction is never held across the HTTP request. See [RELIABILITY.md](RELIABILITY.md) for the failure matrix and known limitations.

## Phase 7 failure analysis and operator recovery

Use operator-triggered analysis to control outbound disclosure and cost. Rules are the default. A malformed provider setting must not block queue startup. The model can select predefined classifications, probable cause codes, retry strategies and recovery actions. The server supplies the explanation and computes policy changes. Zod rejects unknown keys, conflicting retry strategies, duplicate actions and confidence outside [0,1]. Validation and permanent failures cannot receive a replay recommendation. Confidence is a heuristic or model estimate, with no calibration guarantee.

An operator explicitly selects one allowed suggestion. A separate execute request commits a single action. The same authorized user may perform both steps. Manual review and concurrency changes require a human outcome report. The API cannot verify an external operator change. There is no model access to shell commands, files, tools, infrastructure or database connections. Stable DLQ fingerprints provide similarity without sharing raw data or requiring an embedding store.

## Phase 6 dead letters

Use a unique child per failed job for replay idempotency across both API generations. Quarantine requires an explicit audited release before new execution. DLQ version guards operator decisions. Direct-child completion updates outcome without changing the accepted replay revision. Bulk replay sorts locks by DLQ UUID, runs a single transaction and restores request order. DLQ_BULK_LIMIT defaults to 20 and permits 1-100. The outbox repairs publication after a partial Redis failure. External delivery remains at least once. Verify ambiguous effects before replay and retain receiver deduplication across the replay window.

Failure grouping excludes payload, worker and free text so token changes and request-specific messages cannot fragment groups. Archive by age and keep original evidence because deletion is outside Phase 6.

## Phase 4 distributed workers

Reuse the existing queue engine in a trusted worker process to share atomic admission, retry policy and settlement. Store worker presence and renewable ownership in PostgreSQL to keep fencing and attempt updates under one lock. The immutable deadline caps every renewal. A fresh UUID per launch avoids transferring ownership across restarts. Slot-based polling bounds outstanding claims without a prefetch buffer. The fixed handler registry has no dynamic imports, shell execution or payload-selected destinations.

## Phase 5 automatic retries

Reuse Job.policy JSON and default absent retry settings on read so legacy submissions keep their request fingerprints. Workers classify failures using a closed list and send no exception text. Persistent transient failures exhaust the budget. Validation errors stop immediately because repeating unchanged input is unlikely to help. A manual retry preserves the original dead letter and attempt numbers. A parent row lock and existing unique tenant/parent constraint prevent multiple child jobs even after a lost HTTP response.

Accepted for design. Runtime validation is pending. See [architecture](ARCHITECTURE.md).

| Decision | Rationale and cost |
|---|---|
| Modular Node.js processes sharing strict TypeScript domain rules | API, execution, scheduling and analysis scale independently while sharing transition rules. Deploy compatible handler versions together. |
| PostgreSQL ledger with Prisma transactions and outbox | A single commit makes accepted jobs recoverable. Dispatch is eventually consistent and requires repair scans. |
| Custom Redis sorted sets, hashes and bounded Lua | Atomic reservation and indexed deadlines support concurrent workers. Scripts and rebuild logic require integration tests. |
| Provisional reservation then durable admission | A crash between stores cannot silently consume queued work. Two lease checks increase latency and write traffic. |
| At-least-once with stable effect keys | An external effect and acknowledgement can split. Unsafe ambiguity needs human reconciliation. |
| Durable jittered retries and terminal DLQ with linked replay | Preserve attempt history and bound automated retries. Operators must review exhausted jobs. |
| Advisory AI with strict schema and no tools | Untrusted model output cannot authorize replay. Analysis may be unavailable. |
| REST snapshots and best-effort Socket.IO changes | Reconnects recover via reads. Clients must tolerate missed events. |
| Manual Render rollout | Separate web and worker capacity without deployment automation. Operators own migration ordering and rollback. |

## Phase 1

- Use Node 22.19 with native TypeScript stripping during development and strict tsc checks separately. Rewrite relative imports when building ESM for production. Use npm 11 for the lockfile after npm 10 failed resolving Vitest.
- Keep the app factory free of listener and process side effects for Supertest. Report readiness only for dependencies actually used. Keep /livez as an alias for /health.
- Allow exact browser origins only, defaulting to none. CORS is a browser policy and supplies no authorization.
- Bind development stores to loopback with persistent named volumes. Require a local PostgreSQL password outside version control.

## Phase 2

- Prisma 6.19.3 uses a matching generated client and CLI. Pin patched deepmerge-ts and effect versions under @prisma/config to address audit findings. Recheck overrides on upgrades.
- Keep durable history separate from mutable delivery fields. The repository writes event and outbox together. Request keys and effect keys have different scopes and lifetimes.
- Use tenant-scoped foreign keys and restrictive deletes. Keep API key digests only. SQL check constraints supplement Prisma types for lease pairs, valid budgets and lifecycle timestamps.
- Require both stores for readiness in this phase. This is stricter than the future degraded submission mode described in the design. Revisit routing before enabling durable intake during Redis outages.
- Seed only the local development database with repeatable upserts. Integration tests use isolated transaction fixtures and no queue execution.

## Phase 3

- Use Redis Lua and per-queue sorted sets for atomic priority reservation. Only database-confirmed admissions receive work. Use PostgreSQL time for eligibility and the durable timeout.
- Run bounded maintenance inside each API replica for now. Row locks, claim tokens and versioned projection permit competing replicas. Dedicated processes remain a deployment option.
- Reuse Phase 2 API key digests and user roles for tenant isolation. Provision a separate local test identity with all four roles and 24-hour credentials. No new environment variables.
- Return UUID keyset pages and explicit nullable claim results. Keep pause and resume idempotent by setting the target flag. Acknowledgement is idempotent by worker and token. Submission alone needs a client key.
- Use the configured attempt timeout as a fixed lease. Consumers must finish before the deadline. A one-second timeout retry delay is provisional until the retry policy phase.
