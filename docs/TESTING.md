# Testing

## Phase 1 local verification

Use Node 22.19 or compatible newer Node 22 LTS, PowerShell and Docker Desktop with Linux containers. From the repository root install the locked dependencies using npm 11.

```powershell
npx.cmd --yes npm@11 ci
npm.cmd run typecheck
npm.cmd run lint
npm.cmd run format:check
npm.cmd test
npm.cmd run build
npm.cmd start
```

For development use `npm.cmd run dev` instead of build/start. The API runs with defaults without .env. In another terminal run

```powershell
curl.exe -i http://localhost:3000/health
curl.exe -i http://localhost:3000/livez
curl.exe -i http://localhost:3000/readyz
curl.exe -i -H "X-Request-ID: local-test" http://localhost:3000/missing
```

Expect 200 with ok, ok and ready respectively. Expect 404 NOT_FOUND with local-test in the header and error. Press Ctrl+C in the server terminal and check the drain and close logs.

For local stores start Docker Desktop. Generate a local password on first setup only. If .env already exists, retain it and ensure POSTGRES_PASSWORD is set. The database initializes its password only on an empty volume.

```powershell
if (!(Test-Path .env)) {
  $password = node -e "console.log(require('node:crypto').randomBytes(32).toString('hex'))"
  (Get-Content .env.example) -replace '^POSTGRES_PASSWORD=$', "POSTGRES_PASSWORD=$password" | Set-Content -Encoding ascii .env
}
docker compose config --quiet
docker compose up -d --wait
docker compose exec -T postgres psql -U postgres -d queueguard -c 'SELECT 1'
docker compose exec -T redis redis-cli ping
docker compose stop
```

Expect one row and PONG. Local ports 5432 and 6379 bind to loopback only. Use on a trusted development machine. Redis has no local authentication. Volumes persist after stop.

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
