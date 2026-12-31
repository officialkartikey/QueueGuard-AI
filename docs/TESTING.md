# Testing

## Phase 8 reliability

From the repository root in PowerShell, use a local development .env with PostgreSQL and Redis URLs pointing at localhost or 127.0.0.1 without query parameters. Keep NODE_ENV set to development or test. Use local Compose stores only.

```powershell
docker compose up -d --no-recreate
npm.cmd run db:migrate
npm.cmd run typecheck
npm.cmd run lint
npm.cmd run format:check
npm.cmd run build
npm.cmd test
npm.cmd run test:integration
npm.cmd run test:faults
```

The fault command runs seven dedicated cases plus the existing real two-worker crash test. The name filter intentionally skips unrelated integration tests. No API or standalone worker needs to be started. The harness uses fresh fault_ and test_ schemas, UUID tenant and queue namespaces, loopback TCP links for test clients and isolated child processes. It leaves test schemas for inspection. It never flushes Redis, stops Compose services or sends real webhooks. One killed worker, an aborted timeout log and skipped nonmatching cases are expected.

| Injection | Expected observation |
|---|---|
| Disconnect Redis after reservation | Admission and ACK succeed in PostgreSQL. Further claims fail closed and committed work reappears after reconnect. |
| Abandon reservation and outbox dispatch | Expired leases repair on a new engine and two claimants produce one first attempt. |
| Eight producers at capacity one | One new job, seven 429 responses, same-key replay succeeds and an over-capacity DLQ replay creates no child. |
| Lose ACK after recorded delivery | Expiry creates a new attempt, the stale ACK conflicts and the simulated receiver is called once. |
| Reject an outbox write | The failed row backs off, untouched leases clear and both jobs converge after retry. |
| Race ACK with permanent failure | Exactly one settlement wins. Stale webhook execution makes no external call. |
| Cut PostgreSQL during worker polling | No phantom enqueue. A fresh worker UUID appears and a data job succeeds after restore. |
| Kill a child worker mid-handler | Survivor renews, recovers the abandoned job, rejects stale tokens, observes an independent timeout and drains gracefully. |

For a manual restart check, run the dedicated queue submission walkthrough in Phase 6 below. After enqueue and before claim, stop the local API with Ctrl+C in its own terminal, restart with npm.cmd run start:api, verify (Invoke-RestMethod http://localhost:3000/readyz).data.status, then resume the claim. Keep the original queue and job IDs. Use only test jobs. Review [RELIABILITY.md](RELIABILITY.md) before testing external delivery.

## Phase 7 failure analysis and operator recovery

With local stores running and .env configured, use npm.cmd run db:generate, npm.cmd run db:migrate, npm.cmd run db:seed, npm.cmd run build and npm.cmd run start:api for a fresh setup. Stop local processes using the Prisma engine before regeneration on Windows. Skip setup on an updated running API. Leave AI_PROVIDER=rules for local checks.

In a second PowerShell window run the Phase 6 walkthrough below only through the assignment of $path, before quarantine. Then run the following to inspect, approve and execute a retry on that dedicated queue.

```powershell
$report = Send-QueueGuardDlqPost "$path/analysis" @{}
$report | ConvertTo-Json -Depth 8
$control = "recommendations/$($report.id)"
if ($report.advice.actions -contains 'RETRY_JOB') {
  Send-QueueGuardDlqPost "$control/approve" @{action='RETRY_JOB';reason='Dependency verified'}
  Send-QueueGuardDlqPost "$control/execute" @{reason='Ready for replay'}
  Start-Sleep -Seconds 2
  $retry = Send-QueueGuardDlqPost $claim @{}
  if ($retry) { Send-QueueGuardDlqPost "jobs/$($retry.id)/ack" @{token=$retry.token} }
}
(Invoke-RestMethod -Uri "$base/$path/analysis" -Headers $headers).data | ConvertTo-Json -Depth 10
```

Expect a pending report and no child before execution. When at least three similar recent failures exist, rules may suggest INCREASE_BACKOFF instead. Only approve an action after review. Inspect the audit and child outcome in history. Unauthorized calls return 401 or 403. A repeat execution returns 409.

Run npm.cmd test for mocked chat transport, malformed outputs, forbidden fields, timeout with fake timers and local fallback. Run npm.cmd run test:integration for PostgreSQL, Redis, hostile event data, role checks, tenant isolation, approval races, delayed and immediate replay, manual completion, quarantine and recovery history. No real provider key is required.

## Phase 6 dead letters

Use the local .env and Compose services. For a fresh setup run npm.cmd run db:generate, npm.cmd run db:migrate, npm.cmd run db:seed, npm.cmd run build and npm.cmd run start:api. On Windows stop local Node processes using the Prisma DLL before regenerating. Skip startup if the updated API is already running. Use a new dedicated queue with no automatic worker. The following PowerShell uses the HTTP worker protocol to simulate a transient dependency outage followed by a successful replay.

```powershell
$base = 'http://localhost:3000/v1'
$key = node --env-file=.env src/main/key.ts
$headers = @{Authorization="Bearer $key"}
function Send-QueueGuardDlqPost($path,$body) {
  (Invoke-RestMethod -Method Post -Uri "$base/$path" -Headers $headers -ContentType application/json -Body ($body | ConvertTo-Json -Depth 6)).data
}
$name = 'dlq-' + [guid]::NewGuid().ToString()
$q = Send-QueueGuardDlqPost 'queues' @{name=$name}
$headers['Idempotency-Key'] = $name
$j = Send-QueueGuardDlqPost 'jobs' @{queue=$name;type='data.process';payload=@{values=@(2,4)};maxAttempts=1}
$claim = "queues/$($q.id)/claim"
$a = Send-QueueGuardDlqPost $claim @{}
Send-QueueGuardDlqPost "jobs/$($j.id)/fail" @{token=$a.token;errorCode='DEPENDENCY_UNAVAILABLE'}
$d = (Invoke-RestMethod -Uri "$base/dead-letters?queue=$name" -Headers $headers).data.items[0]
$path = "dead-letters/$($d.id)"
$hold = Send-QueueGuardDlqPost "$path/quarantine" @{version=$d.version;reason='verify dependency'}
$free = Send-QueueGuardDlqPost "$path/release" @{version=$hold.version;reason='verified'}
$child = Send-QueueGuardDlqPost "$path/replay" @{version=$free.version;reason='provider restored'}
$b = Send-QueueGuardDlqPost $claim @{}
Send-QueueGuardDlqPost "jobs/$($child.id)/ack" @{token=$b.token}
(Invoke-RestMethod -Uri "$base/$path" -Headers $headers).data | ConvertTo-Json -Depth 8
```

Expect recovered, a dead original with one failed attempt, masked values, one succeeded child and three audit entries. npm.cmd run test:integration additionally exercises retry exhaustion, concurrent replay, rollback on quarantine, successful bulk deduplication, unknown effects and archive eligibility. npm.cmd test covers redaction and validation.

## Phase 4 distributed workers

With local .env configured, run docker compose up -d, npm.cmd run db:migrate, npm.cmd run db:seed, npm.cmd run build and npm.cmd run start:api. Use a fresh queue for this walkthrough. In a second PowerShell window run the following.

```powershell
$base = 'http://localhost:3000/v1'
$key = node --env-file=.env src/main/key.ts
$headers = @{Authorization="Bearer $key"}
$name = 'workers-' + [guid]::NewGuid().ToString()
Invoke-RestMethod -Method Post -Uri "$base/queues" -Headers $headers -ContentType application/json -Body (@{name=$name} | ConvertTo-Json)
$name
```

In each of two further PowerShell windows set $env:WORKER_QUEUE to the printed name, $env:WORKER_TENANT to 'local-development' and $env:WORKER_CONCURRENCY to '1'. Run npm.cmd run start:worker in each. Return to the second window.

```powershell
$ids = 1..2 | ForEach-Object {
  $headers['Idempotency-Key'] = [guid]::NewGuid().ToString()
  $body = @{queue=$name;type='demo.image';payload=@{width=640;height=480;durationMs=9000};timeoutMs=20000} | ConvertTo-Json -Depth 5
  (Invoke-RestMethod -Method Post -Uri "$base/jobs" -Headers $headers -ContentType application/json -Body $body).data.id
}
Start-Sleep -Seconds 12
foreach ($id in $ids) {
  (Invoke-RestMethod -Uri "$base/jobs/$id/attempts" -Headers $headers).data
}
```

Expect two distinct worker IDs with one succeeded attempt each. Use Ctrl+C to drain workers. Run npm.cmd run test:integration for the isolated forced termination test. It forks two real Node processes, kills one, drives API maintenance, checks stale ownership rejection, and drains the survivor via IPC. npm.cmd test covers strict handler schemas and mocked webhook responses without external delivery.

## Phase 5 automatic retries

Run npm.cmd test and npm.cmd run test:integration against local stores. The queue tests inject a clock for promotion and expiry. Redis reservation time remains real. Concurrent reports and ticks must leave one member. Tests cover successful recovery, exhaustion, immediate validation rejection, manual replay and cancellation.

With local .env configured and seeded as below, run npm.cmd run build then npm.cmd start. In a second PowerShell window at the project root, use the configured port (default 3000).

```powershell
$base = 'http://localhost:3000/v1'
$key = node --env-file=.env src/main/key.ts
$headers = @{Authorization="Bearer $key"}
function Send-QueueGuardPost($path,$body) {
  (Invoke-RestMethod -Method Post -Uri "$base/$path" -Headers $headers -ContentType application/json -Body ($body | ConvertTo-Json -Depth 6)).data
}
$name = [guid]::NewGuid().ToString()
$q = Send-QueueGuardPost 'queues' @{name=$name}
$headers['Idempotency-Key'] = $name
$j = Send-QueueGuardPost 'jobs' @{queue=$name;type='task';payload=@{};maxAttempts=2;retry=@{strategy='fixed';baseDelayMs=1000;jitter=0}}
$claim = "queues/$($q.id)/claim"
$path = "jobs/$($j.id)"
$a = Send-QueueGuardPost $claim @{}
$wait = Send-QueueGuardPost "$path/fail" @{token=$a.token;errorCode='NETWORK_TIMEOUT'}
$wait.state
Start-Sleep -Seconds 2
$b = Send-QueueGuardPost $claim @{}
Send-QueueGuardPost "$path/ack" @{token=$b.token}
(Invoke-RestMethod -Uri "$base/$path/attempts" -Headers $headers).data
```

Expect retry_wait, then succeeded with failed and succeeded attempts. If promotion is delayed, repeat the claim until it returns a job. To check exhaustion, repeat with a new queue and replace ack with fail using the second token and NETWORK_TIMEOUT. Expect dead. POST to the dead job's retry route twice with its version and a reason. Both responses should have the same child ID.

## Phase 3 queue verification

Use the setup commands in Phase 2 below including db:seed. Start the API with npm.cmd run build followed by npm.cmd start. In a second PowerShell terminal run the following. Keep the generated credential private. The local helper creates a 24-hour key and a local test user with all four roles. Each run creates a separate development queue.

Use the Phase 5 PowerShell example above with a future runAt in UTC and wait until due before claiming. Skip the failure step and acknowledge the first claim.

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
