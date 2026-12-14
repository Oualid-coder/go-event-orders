# 0002 — At-least-once delivery with idempotent consumers

**Status:** accepted

## Context

A consumer must decide when to commit its offset:

- **before** processing (at-most-once): a crash during processing loses the message — an order that
  is paid but never activated;
- **after** processing (at-least-once): a crash between processing and commit redelivers the
  message — an option activated twice, a customer charged twice.

"Exactly-once delivery" does not exist across a broker and a database. What can be achieved is an
exactly-once **effect**.

## Decision

- Offsets are committed **after** a record is handled or dead-lettered
  ([`internal/kafka/consumer.go`](../../internal/kafka/consumer.go)); auto-commit is disabled.
- Every handler is idempotent through an **inbox**: the `event_id` is inserted into
  `processed_events` in the **same transaction** as the business effect
  ([`internal/inbox`](../../internal/inbox)). A redelivered event violates the primary key and is
  skipped.
- Tables also carry a domain-level guard (`UNIQUE (order_id)` on `payments` and `listing_options`).

## Consequences

- Redelivery, rebalances, relay duplicates and dead-letter replays are all harmless. Proven by
  `TestSameMessageReplayedThreeTimesActivatesOnce` and `TestProcessConcurrentDeliveriesRunEffectOnce`.
- Deduplication costs one insert per event and a table that grows; it would be pruned after the
  topic retention period, beyond which a duplicate can no longer arrive.
- The guarantee covers what is inside the transaction. The PSP call is outside: after a crash
  between the charge and the commit, the event is redelivered and the PSP is called again. The
  `order_id` is passed as the provider's idempotency key so that it deduplicates on its side —
  the same pattern, one hop further.
- The HTTP API applies the same idea to its callers with the `Idempotency-Key` header.

## Alternatives considered

- **Naturally idempotent writes only** (upserts keyed by `order_id`). Enough for the tables, but it
  does not stop a handler from emitting its follow-up event twice. The inbox covers the handler as
  a whole.
- **Kafka exactly-once semantics** (transactional producer + `sendOffsetsToTransaction`). Atomic
  for consume-transform-produce inside Kafka, but the database write is still outside that
  transaction.
