# Architecture decision records

Short records of the decisions that shape the system: context, decision, consequences, and the
alternative that was not chosen.

| # | Decision |
|---|---|
| [0001](0001-transactional-outbox.md) | Transactional outbox instead of dual writes |
| [0002](0002-idempotent-consumers.md) | At-least-once delivery with idempotent consumers |
| [0003](0003-partition-key-and-topics.md) | `order_id` as partition key, one topic per event type |
| [0004](0004-redpanda-for-local-development.md) | Redpanda locally, any Kafka-compatible cluster elsewhere |
| [0005](0005-database-per-service.md) | One database per service |
| [0006](0006-blocking-retries-then-dlq.md) | In-place retries with backoff, then a dead-letter topic |
| [0007](0007-pinned-toolchain.md) | Everything pinned; patched Go toolchain |
