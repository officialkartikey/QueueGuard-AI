# Phase 0 decisions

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
