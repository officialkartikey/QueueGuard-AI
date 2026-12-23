# Testing

## Phase 3 queue verification

Use the setup commands in Phase 2 below including db:seed. Start the API with npm.cmd run build followed by npm.cmd start. In a second PowerShell terminal run the following. Keep the generated credential private. The local helper creates a 24-hour key and a local test user with all four roles. Each run creates a separate development queue.

```powershell
undefined
```

Expect scheduled, running and succeeded with one successful job. Replay the same submission and key to receive the original snapshot. GET the job to see its current state. Test pause with POST /v1/queues/:id/pause and resume with POST /v1/queues/:id/resume.

Run npm.cmd test for unit and HTTP checks, then npm.cmd run test:integration for live stores. The queue suite migrates a unique test schema and uses tenant-specific Redis keys. It retains that isolated data. It covers 12 simultaneous submissions, 24 claimers, mismatched retries, priorities, promotion, expiration, cancellation, pause, HTTP authorization, outbox replay, lost membership and expired reservations. The separate store suite uses rolled-back writes.

## Phase 2 local verification

Use Node 22.19, PowerShell and Docker Desktop with Linux containers. Run from the repository root. The following initializes .env only when missing. For a pre-existing Phase 1 setup, add the two URLs from .env.example and replace PASSWORD with the URL-encoded existing PostgreSQL password. Keep the original password for an initialized volume.

```powershell
npx.cmd --yes npm@11 ci
if (!(Test-Path .env)) {
  $password = node -e "console.log(require('node:crypto').randomBytes(32).toString('hex'))"
  (Get-Content .env.example) -replace '^POSTGRES_PASSWORD=$', "POSTGRES_PASSWORD=$password" -replace ':PASSWORD@', ":$password@" | Set-Content -Encoding ascii .env
}
docker compose up -d --wait
npm.cmd run db:generate
npm.cmd run db:migrate
npm.cmd run db:seed
npm.cmd run db:seed
npm.cmd run typecheck
npm.cmd run lint
npm.cmd run format:check
npm.cmd test
npm.cmd run test:integration
npm.cmd run build
npm.cmd start
```

Seed upserts one local development tenant, user and queue. No API key or job is created. Repeat db:migrate to check that no migrations remain. The store suite rolls back fixture writes. The queue suite uses a dedicated schema. The default test command skips those cases. For development use npm.cmd run dev instead of build/start.

In another terminal run

```powershell
curl.exe -i http://localhost:3000/health
curl.exe -i http://localhost:3000/livez
curl.exe -i http://localhost:3000/readyz
curl.exe -i -H "X-Request-ID: local-test" http://localhost:3000/missing
```

Expect 200 with ok, ok and ready once connected. Expect 404 NOT_FOUND with local-test in the header and error. To test recovery on an idle local instance, stop only the project Redis container with docker compose stop redis. Expect 503 on /readyz and 200 on /health. Run docker compose up -d --wait redis and poll until ready. Repeat with postgres. Press Ctrl+C to drain the server and close clients. Use docker compose stop to stop both stores. Named volumes persist. Use loopback ports 5432 and 6379 only on trusted development machines.

## Phase 0 verification

From the repository root in PowerShell run

```powershell
Get-Item AGENTS.md, docs/ARCHITECTURE.md, docs/PROGRESS.md, docs/API.md, docs/TESTING.md, docs/DECISIONS.md | Select-Object Name, Length
git diff --check
git status --short
```

Expect six nonempty files and no whitespace errors. Open docs/ARCHITECTURE.md in a Mermaid-enabled Markdown preview. Verify the component graph, state diagram and two sequence diagrams. Trace these cases by hand.

1. Start queued at version 7. Reserve with token A and stop before admission. Expire A and reconcile twice. Expect one ready member and zero attempts. Admit B then present A. Expect rejection.
2. Admit B, commit a remote effect and lose the result write. Expire B, schedule a retry and check that the same root/step key resolves the effect. Reject late B completion. With unverifiable provider status expect manual review.
3. Commit success and lose Redis release. Reapply an old queued event and rebuild from PostgreSQL. Expect no executable work.

## Future executable coverage

Phase 1 covers the HTTP foundation and configuration. Implement the following alongside the relevant functionality.

- Vitest unit tests with controlled clocks and randomness for every transition pair, jitter bounds, budget exhaustion, effect keys, redaction and malicious AI output.
- Supertest contract tests for every documented response, authentication, tenant isolation, duplicate keys, invalid payloads, pagination, quotas and stale versions. Test socket authorization, expiry, gaps and reconnect with a real client.
- Run Prisma migrations and Lua against isolated real PostgreSQL and Redis. Race concurrent producers, claims, cancellation, renewals, expiry scans and replay. Assert unique attempts, one active owner, no stale commits and complete event history.
- Kill processes at each persistence boundary in the architecture failure table. Inject lost replies, Redis loss, database outage and stalled handlers. Restore services and assert eventual drain or explicit dead state with bounded attempts.
- Exercise full enqueue, delay, retry, dead, analysis, approved replay and success paths. Load-test lag, memory, pool saturation and graceful shutdown. Rehearse backup restore and manual Render rollback in staging.
- Record exact test, strict type check, lint and build commands once the toolchain exists.
