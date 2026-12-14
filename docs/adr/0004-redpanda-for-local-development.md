# 0004 — Redpanda locally, any Kafka-compatible cluster elsewhere

**Status:** accepted

## Context

Development and tests need a broker that starts fast, on a laptop and in CI, without a multi-node
setup. Production clusters are typically Apache Kafka or a managed equivalent.

## Decision

- Local development (`docker-compose.yml`) and integration tests (testcontainers) run **Redpanda**:
  a single binary speaking the Kafka protocol, ready in a couple of seconds, with a web console.
- The code only uses the **Kafka protocol** through `franz-go`: producer, consumer groups, admin
  API. No Redpanda-specific API is used.
- The Kubernetes manifests **do not deploy a broker**. Kafka is an external dependency, addressed
  through `KAFKA_BROKERS`.

## Consequences

- Fast feedback: the whole integration suite, broker included, runs in about a minute.
- The services run unchanged against Apache Kafka, MSK, Confluent Cloud or Redpanda.
- Tests do not exercise behaviours specific to a multi-broker Kafka cluster (leader election,
  under-replicated partitions). The producer settings that matter there are still in place:
  `acks=all` and idempotence are the client defaults and are not overridden.
- Topics are created by the services only when `KAFKA_ENSURE_TOPICS=true` (local and tests). In a
  real environment they are provisioned with the cluster, with an explicit replication factor.
- Authentication (SASL) and TLS to the broker are not configured: the local broker is plaintext.
  They would be added as client options in `internal/kafka`, fed from Secrets.

## Alternatives considered

- **Apache Kafka in KRaft mode.** Closest to production, but slower to start and heavier in CI for
  no functional difference at the protocol level used here.
- **An in-memory fake broker.** Fastest, but it would not prove consumer group behaviour, offset
  commits or rebalancing — the very things this project is about.
