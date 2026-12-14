# 0001 — Transactional outbox instead of dual writes

**Status:** accepted

## Context

Creating an order must do two things: store the order and publish `order.created`. PostgreSQL and
Kafka do not share a transaction. Writing to both in sequence (a *dual write*) leaves a window where
the process can die between the two:

- database first, then Kafka: the order exists but nobody is ever told — it stays `pending` forever;
- Kafka first, then database: a payment is taken for an order that does not exist.

No ordering of the two writes and no amount of retrying closes that window.

## Decision

Every service writes its outgoing events to an `outbox` table **in the same transaction** as the
business change. A relay publishes the rows to Kafka and marks them published
([`internal/outbox`](../../internal/outbox)). This applies to all three services, including the
consumers that publish a follow-up event: there is no dual write anywhere in the code base.

The relay is a polling loop (250 ms by default) holding a PostgreSQL advisory lock, so a single
replica relays at a time and rows leave in insertion order.

## Consequences

- An event is published **if and only if** its transaction committed. Proven by
  `TestOutboxRepublishesAfterCrashBetweenCommitAndPublish` and
  `TestRelayRolledBackTransactionPublishesNothing`.
- Delivery is **at-least-once**: if the relay dies after publishing and before marking the row, the
  event is published again. Consumers must be idempotent (see [0002](0002-idempotent-consumers.md)).
- Publication lags the commit by up to one polling interval.
- Kafka being down does not make the API unavailable: orders are accepted and events wait in the
  outbox (`outbox_pending_events` grows — that is the alert to set).
- Rows are ordered by an identity column assigned at insert time. Two concurrent transactions can
  commit in the opposite order of their sequence numbers; this cannot reorder the events of one
  order here, because a service emits a single event per order.
- Published rows are not purged. A production system would delete or archive them periodically.

## Alternatives considered

- **Change data capture (Debezium) on the outbox table.** Lower latency and no polling, but adds a
  Kafka Connect cluster to operate. The table and the guarantees would be the same, so the relay
  can be swapped for CDC later without touching the services.
- **Kafka transactions.** They make *Kafka-to-Kafka* processing atomic; they do not include
  PostgreSQL, so the dual-write problem with the database remains.
