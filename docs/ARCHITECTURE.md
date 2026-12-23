# QueueGuard AI architecture

These are design constraints. Implementation has not started.

| State | Planned source of truth |
| --- | --- |
| Durable job records | PostgreSQL |
| Queue coordination and live execution state | Redis |

Document ownership, transitions and recovery for each new state when introduced. Cross-store failure recovery remains undecided.

The processing target is at least once. Repeated delivery is possible, so side effects need idempotency protections. AI recovery suggestions require validation and cannot run arbitrary commands or automatically change infrastructure.