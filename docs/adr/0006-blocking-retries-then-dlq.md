# 0006 — In-place retries with backoff, then a dead-letter topic

**Status:** accepted

## Context

A handler can fail for a transient reason (database restart, lock timeout) or a permanent one
(malformed message, bug). Retrying forever blocks the partition behind one bad message; skipping
silently loses data.

## Decision

- A failed record is **retried in place**, up to `CONSUMER_MAX_ATTEMPTS` (5), with **exponential
  backoff and full jitter** ([`internal/kafka/backoff.go`](../../internal/kafka/backoff.go)).
- After the last attempt the record is published to **`<topic>.dlq`**, unchanged, with headers
  describing the failure (`x-dlq-error`, `x-dlq-attempts`, `x-dlq-original-topic`, partition,
  offset, consumer group, timestamp). Only then is its offset committed.
- Failures that cannot succeed — undecodable envelope, unknown event type, errors wrapped with
  `kafka.Permanent` — skip the retries.
- If the dead-letter publish itself fails, the consumer **stops without committing**. Losing a
  message is never an option; the process restarts and the record is redelivered.
- `replay-dlq` republishes a dead-letter topic to its source topic and stores its progress in a
  consumer group, so a message is replayed once ([`internal/kafka/replay.go`](../../internal/kafka/replay.go)).
- A shutdown during a retry is not a failure: the record stays uncommitted and is redelivered.

## Consequences

- Per-key ordering is preserved: nothing overtakes a record being retried.
- The cost is head-of-line blocking: a poison message delays its partition by the sum of the
  backoffs (a few seconds with the defaults), then gets out of the way.
- Jitter prevents consumers that failed together (dependency outage) from retrying in lockstep.
- A dead-lettered message breaks ordering for its key once replayed. That is acceptable here
  because handlers are idempotent and status transitions only move forward.
- Replay targets the source topic, so every consumer group receives the message again. Groups that
  had processed it skip it through the inbox. The originating group is recorded in a header.

## Alternatives considered

- **Retry topics** (`topic.retry.5s`, `topic.retry.1m`…). Non-blocking and suited to long delays,
  but they give up ordering and add topics and consumers. Worth it when retries last minutes, not
  seconds.
- **Infinite retry.** Right for a strictly ordered log where skipping is impossible; here an order
  is independent from the others and must not hold them hostage.
