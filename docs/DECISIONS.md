# Architecture decisions

## Project constraints accepted before Phase 0

- Build queue operations directly in Redis to keep coordination and atomic state transitions explicit. PostgreSQL owns durable records.
- Use at-least-once delivery with idempotency protections because a worker can fail after performing a side effect and before acknowledging completion.
- Keep AI recovery advisory to prevent recommendations from directly controlling infrastructure.
- Deploy manually on Render. Frontend integration is deferred.

These decisions describe intended behavior. No runtime implementation has been verified.