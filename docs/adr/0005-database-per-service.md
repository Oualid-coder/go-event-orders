# 0005 — One database per service

**Status:** accepted

## Context

Three services need storage. They could share one schema, use one schema each in a shared database,
or own one database each.

## Decision

Each service owns **its own database** (`orders`, `payments`, `activations`) with **its own role**,
and applies its own migrations ([`migrations/`](../../migrations)). Locally the three databases live
on a single PostgreSQL instance to keep the stack light; the init script revokes cross-database
access, so a service cannot connect to another service's data
([`deploy/local/postgres-init.sql`](../../deploy/local/postgres-init.sql)).

## Consequences

- The boundary is enforced by the database, not by convention: a join across services is
  impossible, so the only way to get another service's data is an event.
- Each service evolves and deploys its schema independently. Moving one database to its own
  instance is a connection-string change.
- Data needed by a downstream service must travel in events. `payment.succeeded` carries
  `listing_id` and `option_type` so that the activation service needs no call back to the order
  service (event-carried state transfer).
- The `outbox` and `processed_events` tables exist in every database. That duplication is the
  point: each service's messaging state is transactional with its own data.
- There is no cross-service transaction. Consistency is eventual, and compensation is explicit: a
  declined payment is an event (`payment.failed`) that moves the order to `failed`.

## Alternatives considered

- **One schema per service in a shared database.** Lighter, and permissions can isolate schemas,
  but nothing stops a cross-schema join or a shared migration from creeping in, and the services
  still share connections, locks and failure domain.
- **One shared schema.** Simplest to start with; it couples every deployment and makes the event
  contract decorative.
