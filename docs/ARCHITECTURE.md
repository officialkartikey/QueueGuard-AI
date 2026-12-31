# QueueGuard AI architecture

## Phase 8 reliability

Use [the reliability review](RELIABILITY.md) for the current crash-window matrix, recovery bounds and operational limits. This section takes precedence over historical designs. SQL owns admission after Redis reservation and governs lease expiry even when Redis disconnects. Durable maintenance and Redis reconciliation run independently. Queue capacity is checked inside SQL admission and replay transactions. Built-in webhook delivery reuses confirmed Effect receipts and the original root key.

## Phase 7 failure analysis and operator recovery

The implemented runtime supersedes the earlier optional analysis-worker design. Only the authenticated analysis route calls AnalysisProvider. Enqueue, claims, retries, DLQ insertion, maintenance and readiness have no provider dependency. The API builds bounded evidence and closes database queries before waiting for a model. It records the validated result and creation audit together. A new run appends a RecoveryRecommendation with prompt version v1. The history migration replaces model/prompt uniqueness with a chronological index and preserves prior rows.

Data sent to the model includes a catalog error message and category, up to 20 attempt numbers, error codes, outcomes, elapsed times and worker freshness categories, up to 40 allowlisted lifecycle events and relative timings, job counts by queue state, numeric retry limits and same-tenant fingerprint counts. Similar counts cover other failures at or before this failure, the preceding 24 hours and those since recovered. Use GET /dead-letters/groups and filter by fingerprint to inspect similar jobs. Payloads, exception text, stack traces, event data, identifiers, names, operator notes and credentials are excluded. Raw logs are untrusted. The evidence comes from persisted lifecycle events and attempts.

AI_PROVIDER defaults to rules. To enable remote analysis configure chat, AI_MODEL, AI_API_KEY and the full trusted HTTPS AI_ENDPOINT on the API process. No embedded credentials, query, fragment or redirect is allowed. Use only with permission to share aggregated telemetry. The adapter sends a bearer-authenticated JSON chat request with system and data messages, no tools and response_format json_object. Expect one choices entry with message.content containing JSON. The transport caps bytes at 32768 and content at 4096 characters. Do not distribute API credentials to separate workers.

AI_REQUESTS_PER_MINUTE defaults to 20 (1-600). An atomic Redis counter limits remote calls across API replicas sharing the same Redis instance in a 60-second window. AI_TIMEOUT_MS defaults to 5000 (1-30000), including permit acquisition. Aborted calls, network failures, invalid JSON, invalid schema, exhausted budgets and invalid configuration produce validated local guidance. No second provider is contacted. History records source, requested model, confidence, fingerprint, approval, outcome and actor audit. Source provider denotes accepted remote advice. All other sources use local rules.

Recovery execution locks the recommendation and revalidates the original DLQ revision, archive status and replay safety for queue mutations. A PostgreSQL savepoint isolates a failed action so the transaction can audit the outcome. Successful child insertion, event, outbox, decision and audit commit together. The existing dispatcher projects the child into Redis. Ownership tokens and at-least-once delivery rules continue to apply.

## Phase 6 dead letters

PostgreSQL is authoritative for dead letters. A terminal failure or exhausted budget closes the attempt, inserts one tenant/job failure record, marks the job dead and records an event and outbox row in one transaction. Redis removes execution membership via versioned projection. Dead letters have no separate Redis queue. A database trigger snapshots the queue name and derives a SHA-256 fingerprint from handler, handler version and error code separated by colons. Grouping is tenant-scoped across queues. The migration backfills existing rows and direct-child outcomes.

The DLQ stores a redacted payload summary, safe message and sanitized locations. Only known schema keys survive, with masked values and a count of unknown fields. Detail reads use repeatable-read joins to preserve the original policy, attempt records and worker identity without copying tokens. Legacy records use the original job for safe projections. The protected Job row retains the original payload for execution. Never expose raw job, exception or attempt-token fields through operator APIs.

Replay locks the original job, checks the DLQ revision and status, rejects expired records and unresolved pending or unknown effects, then writes the audit, recovery decision, child, event and outbox atomically. PostgreSQL checks linked inserts and enforces a single child per parent. The child preserves rootId, handler, priority and policy. A trigger tracks the direct child's terminal state even for pre-upgrade workers. Root, parent and replay IDs allow traversal. Follow the failed child for later generations. The audit records state-changing operator actions. Job events cover automated failure and execution transitions.

DLQ_RETENTION_DAYS controls the active replay window using database time (default 30 days, range 1-3650). At the boundary records move into the searchable archive by query. Changing the window also changes eligibility for historical records. No jobs, evidence or audit rows are purged. Plan storage and a separately authorized erasure policy before production.

## Phase 4 distributed workers

This section takes precedence over earlier worker designs. Each trusted standalone Node process connects directly to PostgreSQL and Redis, selects one enabled tenant and queue by name, and creates a fresh Worker UUID. Run at least one API replica for maintenance. Each execution slot claims only when free and backs off with jitter while idle or unavailable. The default is four slots per process, configurable from 1 to 32. Bound total replicas and slots to available store connections and receiver capacity.

Redis Lua reserves a candidate. A PostgreSQL transaction validates queue, job version and eligibility, records the attempt and installs its UUID as the ownership token. The Redis reservation protects admission. PostgreSQL owns execution leases. Managed attempts have a six-second lease capped at the immutable JobAttempt.deadline. Renewals check tenant, worker freshness, running attempt, token and unexpired lease under a job lock. Renewals update only leaseUntil. They do not bump lifecycle versions. A local abort timer subtracts renewal round-trip time. Handlers are cooperative, with bounded synchronous inputs. Success and failure still require live token ownership under lock.

Every two seconds workers heartbeat independently and refresh long-running leases. After six seconds without heartbeat, API maintenance marks runtime workers stopped. Job lease expiry drives Phase 5 recovery as TIMEOUT. A stale attempt cannot settle a replacement. SIGINT and SIGTERM stop new polling and drain admitted work with heartbeats until SHUTDOWN_TIMEOUT_MS, then force exit. A lost heartbeat aborts the session and initiates bounded re-registration. Structured logs include worker, queue, job, attempt and outcome without payloads or tokens.

Use dedicated worker queues. Delivery is at least once. A webhook receiver must deduplicate Idempotency-Key by rootId, including when a request completes after local cancellation.

## Phase 5 automatic retries

This section supersedes earlier retry designs. PostgreSQL owns the policy snapshot, attempt budget, deadlines, history and due time. Claim charges one attempt. Both worker failure and lease expiry lock the job and close the attempt in the transaction that changes state, writes the event and outbox, and creates a dead letter if terminal. Only the first transition samples jitter. The scheduler locks and rechecks before promotion. Redis Lua atomically replaces delayed and ready membership, rejects older versions and preserves live reservations. Publication is eventually consistent across stores. PostgreSQL fences stale claims. Delivery remains at least once. Deduplicate external effects by rootId and step across manual retries.

For failed attempt n starting at 1, B = min(maxDelayMs, baseDelayMs * factor), where factor is 1 for fixed or 2^(n-1) for exponential. Draw U uniformly in [0,1). Delay = min(maxDelayMs, max(retryAfterMs or 0, ceil(B * (1 - jitter * U)))). Add milliseconds to database time at failure processing. A rate hint above the cap is clipped. Polling, pauses and outages can postpone execution. A missing worker and an overrun both expire as TIMEOUT at the lease deadline.

## Phase 3 implemented queue

This section supersedes earlier design sections for the current runtime. The design below still includes future analysis, telemetry and deployment. HTTP replicas run a non-overlapping maintenance tick every 500 ms. No user code runs inside the API. External consumers poll, perform idempotent work and acknowledge using the same worker credential and the returned attempt token.

### Redis keys and complexity

Each key has prefix `qg:v1:{tenantUUID|queueUUID}:`. The braces keep each queue in one Redis hash slot. The client currently connects to a standalone Redis endpoint. Scripts are embedded in src/adapters/redis/queue.ts. N denotes queue membership and B the maximum batch of 50.

| Suffix | Representation | Use |
|---|---|---|
| ready | Sorted set with score equal to negative integer priority | Lowest score wins. Member is a 16-digit due millisecond timestamp, colon and job UUID. Equal scores sort by earlier eligible time then ID. |
| delayed | Sorted set of job UUID scored by due milliseconds | Reconstructible waiting index. PostgreSQL is the promotion clock. |
| members | Hash from job UUID to ready member | Direct removal of the previous entry on state changes |
| versions | Hash from job UUID to zero-padded 20-character decimal version | Lexical comparison avoids Lua numeric precision loss. Terminal tombstones reject late events. |
| owners | Hash from job UUID to random attempt token | Provisional ownership only |
| leases | Sorted set of job UUID scored by Redis expiry milliseconds | A 30-second provisional reservation uses Redis TIME. |

Hash operations are expected O(1). Projection, reservation and release each perform a constant number of hash and sorted set operations, O(log N) per job. Ownership lookup is O(1). Redis memory includes O(N) active entries plus one retained version per historical job. Production needs a tombstone retention policy. Indexed promotion and outbox batches incur database lookups and locks plus O(B log N) Redis work. Repair cycles through active UUIDs in batches, so recovery latency increases with backlog. Exact statistics scan the queue's matching rows. List responses are capped at 100, although filters may scan more rows.

### Commit, delivery and fencing

1. A PostgreSQL advisory transaction lock serializes the tenant and enqueue key. Hash the normalized submitted data with sorted object keys before assigning a default time. The unique request key, response snapshot, job, first event and outbox row commit together. Identical retries return the original snapshot. Changed content conflicts.
2. Eager Redis projection runs after commit. Each transition appends one event and one outbox row. Dispatchers lease unpublished rows with SKIP LOCKED and a token for 30 seconds, reread the job and mark only their own dispatch. Redis errors defer publication with exponential backoff capped at 60 seconds. A crash after Redis and before marking leaves a repeatable projection. Equal-version repair preserves live reservations. A separate active-row scan restores lost membership even for published work.
3. Promotion checks PostgreSQL time under a job lock. Redis ordering covers currently projected eligible work. Delayed work can be late by one or more maintenance ticks. Priority is non-preemptive. Constant higher-priority arrivals can starve lower priorities.
4. Lua removes one ready member and installs its token atomically. Admission takes a shared queue row lock, checks pause, then locks the job and validates tenant, queue, version, state, due time and budget. Cancellation locks the same job and checks the submitted version. A pause blocks later admissions and permits previously admitted work to finish. Committed SQL ownership governs payload release. An abandoned reservation expires and repair restores queued work without consuming an attempt. After admission the database token and hard deadline govern completion even if Redis restarts.
5. Ack requires the same worker key, matching token and live deadline under lock. Repeated successful acknowledgements are safe. A lost response after admission can consume an attempt. At timeout the scanner closes the attempt and moves to retry_wait according to the retry policy, or dead with a dead letter record at the attempt limit. Late acknowledgements conflict. Standalone workers renew leases. A timeout cannot stop an external side effect. Consumers must deduplicate effects by rootId and step. Delivery is at least once within the configured budget.

Legal edges are scheduled or retry_wait to queued, queued to running, running to succeeded, retry_wait or dead, and scheduled, retry_wait or queued to cancelled. Terminal rows cannot transition. PostgreSQL owns status and statistics even while Redis is unavailable. When directly reachable the API can accept durable submissions while readiness is 503. Claims require Redis.

## Phase 2 persistence (historical)

The executable schema is [schema.prisma](../prisma/schema.prisma). The [initial migration](../prisma/migrations/202612240001_init/migration.sql) adds SQL checks and a partial unique index for one running attempt per job. Preserve those when evolving the schema. The later logical design describes the target system.

PostgreSQL owns tenants, users, API key digests, queue policy, job state, attempts, worker identities, history, dead letters, analysis requests, audits, idempotency and effects. Tenant-scoped foreign keys reject references across accounts. JobAttempt.id is the reservation token. createdAt records the attempt start or event occurrence. Job.rootId points to the root job, including itself for a first submission. Higher integer priority sorts first among eligible work. Due times, lease deadlines and versioned history support later scheduling and recovery. Worker.lastSeenAt is a durable observation, never proof of ownership.

JobEvent is immutable by repository convention. A nested Prisma insert creates its one-to-one OutboxEvent in the same transaction. Future state changes must call appendEvent on the same transaction client as the job write. Serializable transactions retry only explicit P2034 conflicts up to twice. Keep network calls outside the callback. Resolve uncertain commit outcomes through durable keys. A committed unpublished event survives Redis loss. Future dispatch may repeat after a Redis write followed by a crash before publication marking. Check durable versions and reconcile from PostgreSQL as detailed below. There is no distributed commit.

Redis will own ephemeral coordination. Phase 2 only connects and probes it. No publication, reservation, scheduler, execution or recovery loop runs. ioredis retries connections with capped jitter, disables offline queuing and avoids automatic resends of ambiguous operations. Readiness requires both Redis PONG and a successful query against the migrated Tenant table. Concurrent probes share one in-flight operation with a two-second caller deadline. Liveness stays independent. Shutdown drains HTTP then disconnects both clients. The configured shutdown deadline bounds total drain time.

## Phase 1 runtime (historical)

src/main/api.ts validates environment settings, creates a Pino logger, starts the HTTP listener and handles SIGINT/SIGTERM. src/adapters/http/app.ts builds an independently testable Express app. Request correlation precedes Helmet, CORS and JSON parsing so parser failures also carry IDs. The error adapter exposes controlled messages. Access logs omit bodies, URLs and headers. Shutdown marks readiness false, stops accepting connections and drains until the configured deadline, then closes remaining HTTP connections.

Compose supplies independent local stores. Neither store participates in HTTP readiness yet. Add a bounded database probe when the API becomes dependent on PostgreSQL. All queue, persistence and AI sections below remain design targets.

Phase 0 design. The service accepts named, one-shot jobs for registered handlers. Delivery is at least once while attempts remain and dependencies recover. Repeated effects are possible. See [decisions](DECISIONS.md), [contracts](API.md) and [verification](TESTING.md).

## Boundaries

```mermaid
flowchart LR
  Client --> API[Express API]
  API --> Producer
  Producer --> PG[(PostgreSQL)]
  API --> Recovery
  Recovery --> PG
  PG --> Dispatcher[Outbox dispatcher]
  Dispatcher --> Queue[Custom queue and Lua]
  Scheduler --> Queue
  Scheduler --> PG
  Queue --> Redis[(Redis)]
  Worker --> Queue
  Worker --> Retry[Retry policy]
  Worker --> PG
  Worker --> Handler
  PG --> Monitor[Monitoring and analytics]
  Redis --> Monitor
  PG --> Analysis[DLQ analysis]
  Analysis --> Model[AI provider]
  Analysis --> PG
  Dispatcher --> Bus[Redis Pub/Sub]
  Bus --> Gateway[Socket.IO gateway]
  Gateway --> Client
```

The Express API authenticates, validates and delegates. The producer accepts work on database commit. Workers reserve only when a handler slot is free. The scheduler runs dispatch, due promotion, expiry scans and reconciliation in separate bounded loops. Retry is a shared pure policy used by workers and the expiry scanner. The dead letter queue (DLQ) is a database view over dead jobs with immutable failure history. Recovery requires an operator. Analysis runs separately so a model outage cannot stall dispatch.

## Target repository

Proposed paths only. Braces list siblings. Each process composes its own adapters. Domain modules depend on typed ports. Only adapters import Prisma, Redis clients or provider SDKs.

```text
/
  AGENTS.md README.md package.json package-lock.json tsconfig.json eslint.config.js vitest.config.ts .env.example
  docs/{ARCHITECTURE,API,DECISIONS,PROGRESS,TESTING}.md
  prisma/{schema.prisma,migrations/}
  src/
    main/{api,worker,scheduler,analysis}.ts
    config/{env,limits}.ts
    domain/{job,attempt,transitions,retry,recovery,events}.ts
    ports/{store,queue,clock,handler,model,publisher}.ts
    services/{producer,dispatch,execute,schedule,reconcile,deadLetters,analyze,recover,analytics}.ts
    handlers/{registry,context}.ts
    adapters/
      http/{app,routes,schemas,auth,limits,errors}.ts
      socket/{gateway,rooms}.ts
      postgres/{client,jobs,attempts,outbox,effects,metrics,audit}.ts
      redis/{client,queue,pubsub,heartbeat}.ts
      redis/lua/{project,promote,claim,renew,release}.lua
      ai/{provider,redact,schema}.ts
    shared/{logging,telemetry,shutdown,errors}.ts
  tests/{unit,integration,contract,concurrency,faults,e2e,fixtures}/
```

Use Node.js LTS and strict TypeScript. Pin compatible versions during implementation. Zod validates configuration, HTTP, sockets, job payloads by handler version, stored messages and model output.

## Lifecycle

```mermaid
stateDiagram-v2
  [*] --> scheduled
  [*] --> queued
  scheduled --> queued
  retry_wait --> queued
  queued --> running
  running --> succeeded
  running --> retry_wait
  running --> dead
  scheduled --> cancelled
  queued --> cancelled
  retry_wait --> cancelled
  succeeded --> [*]
  cancelled --> [*]
  dead --> [*]
```

These are all durable transitions. Use database time. Future submissions start scheduled. A due scanner locks indexed rows in small batches with SKIP LOCKED and promotes only due rows. Cancellation locks and checks the same row. Running jobs cannot be cancelled. A reservation has no durable state until admission. Success requires a live owner. Failure or expiry follows retry policy. Replay creates a new job linked to the dead parent, leaving the original terminal.

Every transition locks the job, checks expected state and version, increments version, updates attempt data and inserts an event in one short Prisma transaction. Never hold locks across remote calls. Use a consistent job then attempt lock order. Retry transient transaction conflicts with bounded jitter and reread after unknown commit outcomes.

## PostgreSQL logical schema

UUID primary keys unless specified. Times are timestamptz in UTC. Fields required unless marked ?. All tenant-owned references enforce matching tenant via composite foreign keys to unique (tenant,id). Index referencing columns. Use SQL migrations for partial indexes and checks. No cascading deletion of execution history.

| Table | Columns and invariants |
|---|---|
| tenants | id, name text, enabled boolean, created_at |
| principals | id, tenant, issuer text, subject text, roles text[], enabled boolean, unique (tenant,issuer,subject) |
| queues | id, tenant, name text, paused boolean, policy jsonb, unique (tenant,name) |
| jobs | id, tenant, queue_id, handler text, handler_version int, payload jsonb, policy jsonb snapshot, state enum above, version bigint initially 1, attempt_count int initially 0, max_attempts int, due_at, active_token UUID?, lease_until?, root_id FK jobs, parent_id FK jobs?, result jsonb?, error_code text?, created_at, updated_at, finished_at? |
| attempts | id (reservation token), tenant, job_id, number int, worker_id UUID, started_at, deadline, ended_at?, outcome enum running/succeeded/failed/expired, error_code text?, sanitized_detail text?, unique (job_id,number), unique job_id where running |
| requests | tenant, operation text including target, key text, canonical_hash text, job_id, response jsonb, created_at, primary key (tenant,operation,key) |
| effects | tenant, root_id, step text, state enum pending/done/unknown, provider_ref text?, updated_at, primary key (tenant,root_id,step) |
| events | id, tenant, job_id, version bigint, kind text, data jsonb, occurred_at, dispatch_token UUID?, dispatch_until?, published_at?, next_try_at, failures int, unique (job_id,version) |
| analyses | id, tenant, job_id, model text, prompt_version text, status enum pending/running/ready/rejected/failed, owner UUID?, lease_until?, tries int, next_try_at, recommendation jsonb?, created_at, updated_at, unique (job_id,prompt_version,model) |
| audit | id, tenant, principal_id, action text, target_id UUID, request_id UUID, reason text, created_at |
| metric_buckets | tenant, queue_id, minute, counts jsonb, latency_histogram jsonb, primary key (tenant,queue_id,minute) |

Root jobs reference themselves. Enforce one child per non-null parent, 0 <= attempt_count <= max_attempts and positive limits. Both lease fields exist only and always while running. Require finished_at exactly for terminal states. Index jobs by (tenant,queue_id,state,created_at,id), due_at for waiting states, lease_until for running and updated_at for repair. Index unpublished events and pending analyses by next_try_at, attempts by started_at and audit by tenant/time. Retain request keys and effect tombstones throughout the supported replay horizon. Disable replay before purging protections. Set retention and payload erasure policy before launch.

## Redis layout and atomicity

Prefix each queue with qg:v1:{tenantUUID|queueUUID}: for a shared hash slot. Use server-generated IDs. No payloads or secrets in Redis.

| Suffix | Type and meaning |
|---|---|
| ready | ZSET job ID scored by eligible epoch milliseconds, ties by ID |
| delayed | ZSET job ID scored by due milliseconds, a wake-up hint |
| versions | HASH job ID to fixed-width decimal durable version |
| owners | HASH job ID to token, worker ID and claimed version |
| leases | ZSET job ID scored by Redis expiry milliseconds |
| workers | ZSET process UUID scored by heartbeat expiry |
| events | Pub/Sub channel for sanitized invalidations |

Use bounded Lua scripts with explicit keys, Redis TIME and validated arguments and key types before writes. Scripts isolate concurrent operations but runtime errors can leave partial changes. Reconcile on errors. No eviction, monitor memory and periodically prune expired worker entries. Keep version tombstones until stale delivery is drained, then compact during rebuild. Database checks still reject old messages.

- Project reads a committed snapshot. Ignore older versions. For equal versions repair missing membership without overwriting a live reservation. Higher versions remove obsolete membership. Waiting goes to delayed, queued to ready, terminal to neither. Running removes ready and delayed and preserves only its matching owner. Never grant ownership from an event.
- Promote uses a committed queued version after the database due check. Scan PostgreSQL independently even if delayed is empty.
- Claim atomically selects one eligible ready member, verifies no owner, removes it, writes a fresh random token with worker and version, and adds expiry. Return ID, version and token. Use bounded polling with idle jitter and round-robin queues. Never repeat a timed-out claim with the same token for another job.
- Renew checks token, worker and unexpired score before extending. Release compares token before deleting owner and lease. Expiry cleanup checks the score again atomically. Never blindly requeue on Redis expiry.

## Admission and completion

```mermaid
sequenceDiagram
  participant C as Client
  participant A as API
  participant P as PostgreSQL
  participant S as Scheduler
  participant R as Redis
  participant W as Worker
  C->>A: Submit with idempotency key
  A->>P: Commit request, job and event
  A-->>C: 202 and job ID
  S->>P: Lease pending event and read job
  S->>R: Project queued version
  S->>P: Mark dispatched
  W->>R: Claim with unique token
  R-->>W: Job ID and version
  W->>P: Guarded admission and attempt insert
  alt Admission committed and reservation confirmed
    W->>W: Run idempotent handler
    W->>P: Guarded outcome and event
    W->>R: Release matching token
  else Lost race or ambiguous result
    W->>P: Resolve token and state before any work
  end
```

Redis owns live reservations and worker presence. PostgreSQL owns admission, attempt budget, durable lease deadline and final outcomes. Admission requires the exact queued version, due time, enabled queue and remaining budget. Increment attempt_count for the monotonic per-job fence and insert the attempt with its immutable hard deadline. Confirm Redis ownership again before starting. If either check is uncertain, do no work. Resolve by token or let expiry recover.

Start with 30 s leases, renew every 10 s and publish independent worker presence every 10 s with 30 s expiry. Renew Redis first, then conditionally extend the database lease using current database wall time after locking, capped at the handler deadline (default 5 minutes). Heartbeats do not bump lifecycle version. Stop and signal abort on lost ownership or uncertain renewal, isolate CPU-bound work and terminate unresponsive handlers. Presence is diagnostic only. Finalization checks running state, token, attempt number and unexpired database lease under lock. A stale process cannot commit. External effects may outlive an abort.

## Retry and duplicate effects

Default five admitted attempts including the first. Snapshot policy at submission. Retry timeouts, expiry, throttling and temporary dependency failures when safe. For failed attempt n draw uniform jitter from zero through min(300 s, 2 s times 2^(n-1)). Honor a longer valid provider retry floor within the job policy or dead-letter for review. Persist due_at once. Invalid payloads at ingress fail validation. Permanent handler errors, unsafe ambiguous effects and exhausted budgets go dead with a reason.

Scope request keys by tenant and operation. Insert in the job transaction under a unique constraint. On conflict reread the winner, return its stored response for identical normalized input or 409 on mismatch. Hash before adding dynamic defaults. A fresh key represents new intent.

Use a stable tenant/root/step key across attempts and replays. Commit local business mutations and the unique effect record together. For remote effects persist intent first, send that same provider idempotency key and reconcile ambiguous outcomes before retrying. Require provider deduplication across the retry horizon or a reliable status check. Otherwise quarantine uncertain work for manual verification, including pending intents after a crash. Use monotonic fences where the downstream supports them. A lease alone cannot prevent duplicate sends.

## Cross-store repair

```mermaid
sequenceDiagram
  participant W as Worker
  participant R as Redis
  participant P as PostgreSQL
  participant S as Scheduler
  W->>R: Reserve job version 7
  Note over W,P: Crash before PostgreSQL admission
  S->>R: Remove expired token conditionally
  S->>P: Read current durable state
  alt Still queued at version 7
    S->>R: Restore ready membership once
  else Running
    S->>P: Only expire if durable lease elapsed
  else Terminal
    S->>R: Project terminal version
  end
```

Events double as a transactional outbox. Dispatchers take short expiring claims with SKIP LOCKED, commit, project current state, publish invalidation and mark dispatched by claim token. Retry failures with capped jitter and alert on oldest pending age. Duplicate and reordered notifications are expected. Independent periodic keyset scans repair queued and waiting rows, expire running rows and sweep orphan Redis entries against PostgreSQL. Bound batches and cycle through every queue. On full Redis loss rebuild from current rows including already published work. Let existing database leases expire safely.

| Failure | Recovery |
|---|---|
| Commit before HTTP response or Redis enqueue | Client repeats key. Dispatcher eventually projects committed work. |
| Redis write before dispatch marker | Dispatch lease expires. Repeat version-aware projection. |
| Redis claim before database write | Diagram above. No attempt charged. A late claimant still needs admission and ownership confirmation. |
| Admission committed before handler starts | Expiry consumes that attempt. Scanner locks and rechecks token and deadline, closes attempt and commits retry or dead plus event. |
| Effect succeeded before result commit | Resolve stable effect key. Unknown unsafe outcomes require operator review. |
| Completion committed before Redis release | Terminal projection cleans up. Stale claims fail admission. |
| Redis renewal succeeds but database renewal fails | Stop handler. Durable expiry governs retry. A stale Redis token cannot authorize completion. |
| Database unavailable | Reject new writes with 503, halt admission and stop on failed renewal. Resolve uncertain commits by key or token. |
| Redis unavailable or full | Accept durable submissions within backlog limits, suspend claims, alert and repair after recovery. |
| Scheduler outage or duplicate scanners | Delays grow until restart. Row locks and conditional updates serialize recovery. |

## Recovery, security and observability

Entering dead persists the failure and optionally inserts an analysis request atomically. Analysis workers lease rows using database time, reclaim expired analysis leases and guard results by owner. Limit provider calls by tenant budget, timeout and three tries. Send only allowlisted redacted error codes, timing and handler metadata with tenant consent. Treat text as hostile. Zod accepts only a bounded summary, evidence codes, confidence in [0,1] and an enum of review, retry_candidate or fix_input. Reject extra fields and unsafe output. Give the model no tools or database access. Render advice as inert text. Invalid output or unavailable AI leaves manual review available.

An operator checks effect safety and supplies a reason. Recovery locks the dead row, verifies tenant, version, handler availability, policy and unresolved effects, then commits child, request, audit and event together. Reuse immutable input and root effect keys. Changed input requires a separately authorized submission. No automatic replay or infrastructure changes.

Verify signed access tokens against trusted issuer, audience, expiry and algorithm allowlist. Resolve enabled tenant membership and roles server-side. Scope every query and room by tenant. Use TLS, restricted store credentials per process, secret rotation, strict origin allowlists, body limits, tenant quotas, bounded concurrency and centralized sanitized errors. No user-supplied code, shell commands or arbitrary handler URLs. Log structured request, job, attempt and event IDs without tokens, raw payloads or provider responses.

Monitor committed counts by state, attempt durations, retry rate, dead arrivals, oldest eligible age, dispatch lag, worker presence and expired leases. Recompute closed minute buckets from durable events and attempts with idempotent upserts and late-data repair. Use Redis only for live gauges. Alert on growing lag, dead spikes, memory pressure and ready work with no workers. Each gateway subscribes to Redis and emits locally to authorized rooms. Clients refresh on gaps, reconnect and periodically to catch silent loss.

## Manual Render deployment

1. Provision [Postgres](https://render.com/docs/postgresql) and [Key Value](https://render.com/docs/key-value) in one region and workspace. Use internal addresses, restrict external access, configure noeviction, verify Lua support and test backup restoration. Budget database connections across replicas.
2. From the same pinned revision create one public Node web service for Express and Socket.IO on the assigned port and separate private [background workers](https://render.com/docs/background-workers) for execution, scheduling and optional analysis. Use [WebSocket](https://render.com/docs/websocket) transport only across replicas. Disable automatic deployment. Configure scoped secrets in Render, with the model credential only on analysis.
3. Once implemented, install locked dependencies, generate Prisma client, compile including Lua assets and run reviewed backward-compatible migrations once before rollout. Start scheduler, workers and API manually. Check readiness, submit a harmless job and verify durable outcome, event and queue drain. Enable analysis only after consent and redaction checks.
4. Scale worker replicas against lag and downstream capacity. On termination stop claiming, drain within shutdown budget and let unfinished leases expire. Roll back to a compatible revision, retaining schema and handler versions until old jobs drain. After database restoration pause execution and reconcile external effects before rebuilding Redis.

## Limits

Two stores increase operating cost and heartbeat writes. No cross-store transaction, strict FIFO, global fairness, guaranteed socket delivery or exactly-once effects. One hot queue is limited by one Redis slot. Clock skew and long pauses can delay or duplicate work. Synchronize clocks and test defaults under load. Backups can lose recent commits. Resolve recovery objectives, provider retention, capacity and alert thresholds before production. Frontend integration is deferred.
