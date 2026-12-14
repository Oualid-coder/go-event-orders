# 0003 — `order_id` as partition key, one topic per event type

**Status:** accepted

## Context

Kafka orders messages within a partition only. The key decides the partition, so choosing the key is
choosing which messages stay ordered relative to each other — and how load is spread.

## Decision

- **Key = `order_id`** for every event. All events of an order on a topic share a partition and are
  consumed in production order; different orders spread across partitions and are processed in
  parallel by the consumer group.
- **One topic per event type** (`order.created`, `payment.succeeded`, `payment.failed`,
  `option.activated`), each with its dead-letter topic `<topic>.dlq`.
- Within a partition a consumer handles one record at a time and retries in place
  (see [0006](0006-blocking-retries-then-dlq.md)), so ordering survives failures.

## Consequences

- A consumer subscribes only to what it needs: the activation service never sees a failed payment.
- **There is no ordering across topics.** The order service reads `payment.succeeded` and
  `option.activated` from two topics and may handle the activation first. Its status transitions
  therefore only move forward (`pending → paid → activated`, `pending → failed`): a late
  `payment.succeeded` on an activated order changes nothing. Proven by
  `TestOutOfOrderEventsNeverMoveStatusBackwards`.
- Orders are independent and of similar volume, so the key spreads load evenly; there is no hot
  partition. A key such as `user_id` or `listing_id` would create one for heavy users.
- The partition count is fixed up front: adding partitions later changes the key → partition
  mapping and breaks ordering for in-flight orders.

## Alternatives considered

- **One topic per aggregate** (`orders`, `payments`) carrying several event types. Gives a total
  order per order across event types, at the price of every consumer filtering events it does not
  care about. The forward-only state machine is needed anyway to be robust, and makes this
  unnecessary.
- **No key (round-robin).** Better spread, but two events of the same order could be handled
  concurrently by two consumers.
