# go-event-orders

[![CI](https://github.com/Oualid-coder/go-event-orders/actions/workflows/ci.yml/badge.svg)](https://github.com/Oualid-coder/go-event-orders/actions/workflows/ci.yml)

An event-driven order system in Go and Kafka: a user buys a paid option for a classified ad
("boost" bumps it to the top, "urgent" adds a badge), and three services carry the order from
`pending` to `activated` through events only.
It demonstrates what makes such a system correct when things go wrong — **transactional outbox,
idempotent consumers, retries, dead-letter queue and replay** — each backed by a test that proves it.

```
make up && make demo      # needs Docker only
```

## Architecture

Three services, one database each, no synchronous call between them. Each topic carries one event
type; every message is keyed by `order_id`.

```mermaid
flowchart LR
    client([Client]) -- "POST /orders<br/>Idempotency-Key" --> order

    subgraph order-service
        order[HTTP API] --> odb[(orders DB<br/>orders · outbox · inbox)]
        odb -. relay .-> orelay((outbox<br/>relay))
    end
    subgraph payment-service
        pay[consumer + PSP] --> pdb[(payments DB<br/>payments · outbox · inbox)]
        pdb -. relay .-> prelay((outbox<br/>relay))
    end
    subgraph activation-service
        act[consumer] --> adb[(activations DB<br/>listing_options · outbox · inbox)]
        adb -. relay .-> arelay((outbox<br/>relay))
    end

    orelay --> t1[[order.created]] --> pay
    prelay --> t2[[payment.succeeded]] --> act
    prelay --> t3[[payment.failed]]
    arelay --> t4[[option.activated]]
    t2 --> order
    t3 --> order
    t4 --> order

    pay -. "after N failed attempts" .-> dlq[[&lt;topic&gt;.dlq]]
    dlq -. "replay-dlq" .-> t1
```

| Service | Consumes | Publishes | Owns |
|---|---|---|---|
| `order-service` | `payment.succeeded`, `payment.failed`, `option.activated` | `order.created` | orders, idempotency keys |
| `payment-service` | `order.created` | `payment.succeeded`, `payment.failed` | payments (simulated PSP) |
| `activation-service` | `payment.succeeded` | `option.activated` | active options per listing |

Every event uses the same envelope ([`internal/events`](internal/events/envelope.go)):
`event_id`, `event_type`, `occurred_at`, `order_id`, `version`, `payload`.

### Nominal flow

```mermaid
sequenceDiagram
    autonumber
    actor C as Client
    participant O as order-service
    participant K as Kafka
    participant P as payment-service
    participant A as activation-service

    C->>O: POST /orders (Idempotency-Key)
    Note over O: ONE transaction:<br/>idempotency key + order(pending) + outbox(order.created)
    O-->>C: 201 Created, status=pending
    O-)K: order.created (outbox relay)
    K-)P: order.created
    P->>P: charge PSP (approved)
    Note over P: ONE transaction:<br/>inbox(event_id) + payment + outbox(payment.succeeded)
    P-)K: payment.succeeded
    K-)O: payment.succeeded → status=paid
    K-)A: payment.succeeded
    Note over A: ONE transaction:<br/>inbox(event_id) + listing_option + outbox(option.activated)
    A-)K: option.activated
    K-)O: option.activated → status=activated
    C->>O: GET /orders/{id}
    O-->>C: 200 OK, status=activated
```

### Failure flows

```mermaid
sequenceDiagram
    autonumber
    participant O as order-service
    participant K as Kafka
    participant P as payment-service
    participant A as activation-service
    participant D as payment.succeeded.dlq

    rect rgba(220, 80, 80, 0.12)
    Note over O,A: Business failure — the payment is declined
    K-)P: order.created
    P->>P: charge PSP (declined)
    P-)K: payment.failed
    K-)O: payment.failed → status=failed
    Note over A: never receives anything: no activation
    end

    rect rgba(230, 160, 40, 0.14)
    Note over O,D: Technical failure — the handler keeps failing
    K-)A: payment.succeeded
    loop N attempts, exponential backoff + jitter
        A->>A: handle → error
    end
    A-)D: message + headers (error, attempts, origin)
    Note over A: offset committed: the partition is not blocked
    Note over D: fix the cause, then `make replay-dlq TOPIC=payment.succeeded`
    D-)K: payment.succeeded (replayed)
    K-)A: payment.succeeded → activated
    K-)O: payment.succeeded → ignored (event_id already processed)
    end
```

## Quickstart

```sh
make up      # builds the 3 images and starts them with Redpanda, Postgres, Jaeger, Prometheus
make demo    # creates an order, replays the same Idempotency-Key, follows the status
```

```
POST /orders  (Idempotency-Key: 681a8b38-…)
  {"id":"01a272a7-…","option_type":"boost","amount_cents":499,"status":"pending",…}

Same request again, same key: no second order
  identical response, order 01a272a7-…

GET /orders/01a272a7-…
  status: pending
  status: activated
```

Then try the failure paths:

```sh
PSP_FAILURE_RATE=1 make up && make demo      # every payment is declined → status: failed
make replay-dlq TOPIC=payment.succeeded      # reinject a dead-letter topic
make down                                    # stop everything, delete the data
```

| | URL |
|---|---|
| Order API | <http://localhost:18080> |
| Jaeger (traces) | <http://localhost:16686> |
| Redpanda Console (topics, messages, consumer groups) | <http://localhost:18085> |
| Prometheus | <http://localhost:19090> |

## Guarantees — and their limits

| Guarantee | How | Limit, stated honestly |
|---|---|---|
| **No lost event** | Transactional outbox: the event is committed with the business change, then relayed. Producer waits for all in-sync replicas. | Publication is asynchronous (≤ `OUTBOX_POLL_INTERVAL`, 250 ms by default). Published rows are kept: a purge job is not implemented. |
| **At-least-once delivery** | Offsets are committed only after the message is handled or dead-lettered. | Duplicates are expected by design: a crash between handling and commit redelivers the message. |
| **Exactly-once *effect*** | Inbox: `event_id` is inserted in the same transaction as the effect; a duplicate hits the primary key and is skipped. | Exactly-once holds for the database. An external call (the PSP) can still be repeated: it receives the `order_id` as idempotency key so the provider can deduplicate. |
| **Idempotent API** | `Idempotency-Key` stored in the same transaction as the order, with the response to replay. | Keys are global and never expire here; with authentication they would be scoped per user and given a TTL. |
| **Per-order ordering** | Partition key = `order_id`; one record at a time per partition; retries block the partition. | Ordering holds *within a topic*. Across topics there is none, so the order status only ever moves forward (`option.activated` before `payment.succeeded` is handled). A poison message delays its partition for the duration of its retries. |
| **Poison messages are contained** | N attempts with exponential backoff and full jitter, then `<topic>.dlq` with error, attempt count and origin headers. | Replay goes back to the source topic, so every consumer group sees the message again; the inbox makes that harmless. |
| **Graceful shutdown** | SIGTERM → stop polling, finish the message in flight, commit, leave the group, drain HTTP. | Bounded by `SHUTDOWN_TIMEOUT`; past it the message is redelivered (and deduplicated). |

## The proofs

Each claim above is a test. `make test` runs the unit tests; `make test-integration` runs the rest
against real PostgreSQL and Redpanda containers (testcontainers), all with the race detector.

| Claim | Test |
|---|---|
| Same message replayed 3 times → one activation | [`TestSameMessageReplayedThreeTimesActivatesOnce`](internal/activation/activation_integration_test.go) |
| Same `Idempotency-Key` twice → one order, same response | [`TestSameIdempotencyKeyCreatesOneOrderAndReturnsSameResponse`](internal/order/order_integration_test.go) |
| PSP failure → `failed`, no activation | [`TestDeclinedPaymentFailsOrderWithoutActivation`](test/e2e/e2e_test.go) |
| Poison message → DLQ after N attempts, then `replay-dlq` reprocesses it | [`TestPoisonMessageIsDeadLetteredThenReplayed`](internal/kafka/kafka_integration_test.go) |
| Crash between DB write and publish → the outbox republishes, nothing lost | [`TestOutboxRepublishesAfterCrashBetweenCommitAndPublish`](test/e2e/e2e_test.go) |
| End to end: `POST /orders` → `activated`, in a single trace | [`TestOrderIsPaidThenActivated`](test/e2e/e2e_test.go) |

## Observability

- **Traces** — the W3C trace context travels in the Kafka headers and through the outbox table, so
  one order is one trace across the three services. In Jaeger, pick `order-service` and open a
  `POST /orders` trace.
- **Logs** — JSON (`log/slog`); every line carries `order_id`, `event_id` and `trace_id`:
  `make logs | grep <order_id>` tells the whole story of an order.
- **Metrics** — each service exposes `/metrics`:

  | Metric | Meaning |
  |---|---|
  | `events_processed_total{topic,outcome}` | messages consumed (`processed` / `dead_lettered`) |
  | `event_handler_failures_total{topic}` | failed attempts, retries included |
  | `events_dead_lettered_total{topic}` | messages sent to a DLQ — alert on any increase |
  | `event_processing_duration_seconds{topic}` | handling latency, retries included |
  | `outbox_pending_events` | events waiting for publication — alert if it keeps growing |

- **Probes** — `/healthz` (liveness, process only) and `/readyz` (readiness, checks PostgreSQL and Kafka).

## Development

```sh
make help               # every target
make test               # unit tests, -race
make test-integration   # integration + end-to-end tests, -race (Docker)
make lint               # golangci-lint, strict configuration
make vuln               # govulncheck
make scan               # build images + Trivy, fails on HIGH/CRITICAL
make helm-lint k8s-validate
make tf-fmt tf-validate # Terraform formatting and validation
```

Nothing needs to be installed besides Go and Docker: tools run at pinned versions through
`go run` or pinned images. Configuration is documented in [`.env.example`](.env.example).

## Deployment

- [`deploy/k8s`](deploy/k8s) — Kustomize base and a `local` overlay.
- [`deploy/helm`](deploy/helm/go-event-orders) — the equivalent Helm chart.

Both run the pods as non-root with a read-only root filesystem, all capabilities dropped,
liveness/readiness/startup probes, resource requests and limits, and default-deny NetworkPolicies.
**Kafka and PostgreSQL are deliberately not part of the manifests**: they are stateful platform
components (managed service or operator), referenced by address and by Secret. The Secrets shipped
are examples with placeholder values.

### Infrastructure as code (Terraform)

[`terraform/`](terraform) describes those two stateful dependencies as code and provisions them
locally with the Docker provider: a private network, PostgreSQL (one database and one role per
service, data on a named volume) and Redpanda. No cloud account, no credential in the repository:
the PostgreSQL superuser password is generated by Terraform and lives only in the local state.

```sh
make tf-plan      # show what would be created, save the plan to terraform/tfplan
make tf-apply     # apply exactly that plan; returns once both containers are healthy
make tf-destroy   # delete everything, including the PostgreSQL volume
```

| File | Content |
|---|---|
| [`versions.tf`](terraform/versions.tf) | exact Terraform and provider versions, provider configuration |
| [`variables.tf`](terraform/variables.tf) | name prefix, host ports, images pinned by digest |
| [`main.tf`](terraform/main.tf) | network, volume, images and the two containers with their health checks |
| [`outputs.tf`](terraform/outputs.tf) | broker and database addresses, generated password (sensitive) |
| [`.terraform.lock.hcl`](terraform/.terraform.lock.hcl) | provider checksums for Linux and macOS, verified at every `init` |

Host ports are `25432` (PostgreSQL) and `29092` (Kafka), bound to `127.0.0.1`, so this stack can
run next to `make up`. To run a service against it:

```sh
KAFKA_BROKERS=localhost:29092 KAFKA_ENSURE_TOPICS=true \
DATABASE_URL='postgres://orders:orders@127.0.0.1:25432/orders?sslmode=disable' \
go run ./cmd/order-service
```

Terraform itself runs from its pinned image (`hashicorp/terraform:1.17.3`), like the other tools.
The state is a local file ignored by git, because it contains the generated password; a shared
environment would use a remote backend with locking and encryption. CI checks `terraform fmt` and
`terraform validate` on every push; it never applies anything.

## Going further

- [`ARCHITECTURE.md`](ARCHITECTURE.md) — repository layout and the role of each package.
- [`docs/adr`](docs/adr) — the decisions and their trade-offs.
