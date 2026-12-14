# Architecture

How the repository is organised and what each package is responsible for. For the *why* behind the
main decisions, see [`docs/adr`](docs/adr).

## Layout

```
cmd/
  order-service/        main: 10 lines, delegates to internal/app
  payment-service/
  activation-service/
  replay-dlq/           CLI: republish a dead-letter topic to its source topic
internal/
  events/               the event contract: envelope, types, payloads, topic names
  kafka/                producer, consumer (retry → DLQ), DLQ replay, trace propagation
  inbox/                idempotent handling: processed_events in the handler's transaction
  outbox/               transactional outbox: Insert (in a tx) and the Relay
  app/                  runtime shared by the 3 services: wiring, lifecycle, shutdown
  order/                order service: HTTP API, idempotency keys, status projection
  payment/              payment service: PSP port, simulated PSP, order.created handler
  activation/           activation service: payment.succeeded handler
  platform/
    config/             typed environment configuration, all errors reported at once
    logging/            slog JSON logger adding order_id / event_id / trace_id from the context
    telemetry/          OpenTelemetry tracer provider and W3C propagator
    metrics/            Prometheus collectors (one registry per service instance)
    postgres/           connection pool and goose migrations
    httpserver/         graceful HTTP server, /healthz /readyz /metrics
  testutil/             testcontainers helpers (integration build tag)
migrations/             SQL migrations, one directory per service, embedded in the binaries
test/e2e/               the three services in-process against real Postgres + Redpanda
deploy/
  local/                Postgres init script and Prometheus config for docker-compose
  k8s/                  Kustomize base + local overlay
  helm/                 equivalent Helm chart
docs/adr/               architecture decision records
```

## Dependency rules

```mermaid
flowchart TD
    cmd --> app
    cmd --> order & payment & activation
    order & payment & activation --> app
    order & payment & activation --> inbox & outbox
    app --> kafka & outbox & platform
    outbox --> kafka
    kafka --> events
    order & payment & activation --> events
```

- The three service packages never import each other. What they share is the **event contract**
  (`internal/events`), not code or tables.
- `internal/events` depends on nothing in the project: it is the only coupling between services and
  is versioned (`version` in the envelope).
- `internal/platform/*` packages are leaf utilities with no business knowledge.

## The path of a message

### Producing: `outbox`

1. A use case opens a transaction, writes its business rows and calls `outbox.Insert(ctx, tx, event)`.
   The current trace context is stored with the row.
2. `outbox.Relay` polls unpublished rows in `seq` order, publishes each one synchronously
   (`acks=all`, idempotent producer) and marks it published.
3. The relay holds a PostgreSQL advisory lock for the pass: with several replicas, exactly one
   relays at a time, so insertion order is preserved. On the first failed publish the pass stops —
   again to keep order — and resumes at the next tick.

### Consuming: `kafka.Consumer`

1. `PollRecords` returns a batch; rebalances are blocked until the batch is settled
   (`BlockRebalanceOnPoll`), so a partition is never revoked mid-record.
2. Each record goes through `processor.process`: decode the envelope, call the handler, retry with
   backoff, and dead-letter after `CONSUMER_MAX_ATTEMPTS`. Undecodable messages and errors wrapped
   with `kafka.Permanent` skip the retries.
3. Offsets of settled records are committed **after** processing (`CommitRecords`), also during
   shutdown.
4. If a record can neither be handled nor dead-lettered, `Run` returns an error and the process
   exits without committing: the orchestrator restarts it and the record is redelivered.

### Handling: `inbox`

Handlers wrap their effect in `inbox.Process(ctx, pool, eventID, fn)`: the event ID is inserted
into `processed_events` and `fn` runs in the same transaction. A duplicate delivery conflicts on the
primary key and `fn` is not called.

A handler that also publishes (payment, activation) calls `outbox.Insert` inside `fn`, so the three
writes — inbox row, business row, outgoing event — are one atomic unit.

## Service runtime: `app`

`app.Run` starts three components under one `errgroup`: the consumer, the outbox relay and the HTTP
server. A SIGTERM cancels the shared context and each component drains; if one fails, the others
are stopped and the process exits non-zero. Every service — even those without a public API — serves
`/healthz`, `/readyz` and `/metrics`.

A service describes itself with an `app.Spec` (migrations, consumer group, topics, handler, optional
API); see [`internal/order/spec.go`](internal/order/spec.go).

## Data ownership

| Database | Tables | Owner |
|---|---|---|
| `orders` | `orders`, `idempotency_keys`, `outbox`, `processed_events` | order-service |
| `payments` | `payments`, `outbox`, `processed_events` | payment-service |
| `activations` | `listing_options`, `outbox`, `processed_events` | activation-service |

Migrations are applied at startup under a session advisory lock (safe with several replicas).

## Testing strategy

| Level | Where | Needs |
|---|---|---|
| Unit | `*_test.go` next to the code (retry/DLQ logic, backoff, envelope, validation, config) | nothing |
| Integration | `*_integration_test.go` (`integration` build tag): each package against real PostgreSQL / Redpanda | Docker |
| End to end | `test/e2e`: three services in-process, driven through HTTP | Docker |

Each test gets its own database; Kafka tests use unique topics or consumer groups, so tests are
independent and run with `-race`.
