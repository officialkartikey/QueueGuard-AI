# QueueGuard AI project rules

Build a production-oriented reliable distributed job queue with intelligent dead letter recovery. Explain decisions as a technical mentor.

## Scope and workflow

- Work incrementally, one phase at a time. Never implement a future phase without explicit user permission.
- Inspect the repository before modifying files. Preserve working functionality and avoid unnecessary rewrites.
- Never delete user files or run destructive commands without explicit permission.
- Never hide errors or claim functionality works without verifying it.

## Engineering

- Use strict TypeScript. Avoid unnecessary any types.
- Apply modular architecture, SOLID, separation of concerns and clean coding practices.
- Deliver working functionality. No placeholders, fake APIs, mock production data or incomplete implementations.
- Validate external inputs with Zod. Use structured logging and centralized error handling.
- Never expose secrets or hardcode credentials. Maintain .env.example with documented environment variables as they are introduced.
- Choose stable, mutually compatible dependencies and avoid unnecessary packages.

## Reliability and safety

- Build the core queue directly with Redis. Do not use BullMQ, RabbitMQ or another ready-made queue engine.
- Use PostgreSQL for durable records and Redis for coordination and execution state. Document the source of truth for each state.
- Use atomic Redis operations or Lua scripts wherever required.
- Handle concurrency, races, duplicates, worker crashes, network failures and partial failures.
- Implement at-least-once processing with idempotency protections. Never claim exactly-once execution.
- Validate AI recommendations. Never let them execute arbitrary commands or automatically modify infrastructure.

## Delivery

- Do not add CI/CD, GitHub Actions, Jenkins or Kubernetes. Deployment will be manual on Render.
- The frontend will be generated separately and integrated later.

## End of every phase

1. Run relevant tests and TypeScript type checking. Run lint and build checks where applicable. Fix failures before declaring completion.
2. Maintain AGENTS.md and docs/ARCHITECTURE.md, docs/PROGRESS.md, docs/API.md, docs/TESTING.md and docs/DECISIONS.md. Record completed work and pending tasks in progress. Update relevant documentation and environment variables.
3. Report actual commands and results, distinguish tested and untested behavior, list all created or modified files, explain important architectural decisions and provide exact manual testing instructions.
4. Stop and wait for explicit user approval before proceeding.
## Phase 5 invariants

Keep failure and expiry on the same transactional retry path. Preserve rootId across manual retries and never return attempt tokens from history. Use deterministic queue clocks for retry tests.

## Phase 4 worker invariants

Keep managed worker leases bounded by the original attempt deadline. Preserve token fencing and backpressure. Register only reviewed handlers with strict input schemas and cooperative cancellation. Never resolve executable code or webhook destinations from payloads.

## Phase 6 DLQ invariants

Keep replay controls shared across job and DLQ routes. Preserve the original failure, tenant boundary, root identity and unique child. Never expose raw payloads, tokens or exception text in DLQ responses. Retention archives records without deleting evidence.

## Phase 7 analysis invariants

Keep model calls off the queue execution path. Send only allowlisted evidence and treat all provider data as untrusted. Validate advice with strict Zod schemas. Require an explicit operator choice and separate execution. Audit outcomes atomically. Infrastructure changes remain manual.

## Phase 8 reliability invariants

Keep SQL admission authoritative after Redis reservation. Apply capacity checks to every new root and replay child. Preserve bounded recovery budgets and document crash windows in docs/RELIABILITY.md. Keep fault injection confined to isolated local tests. Never claim exactly-once delivery.
