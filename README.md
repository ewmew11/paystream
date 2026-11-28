# paystream

[![CI](https://github.com/ewmew11/paystream/actions/workflows/ci.yml/badge.svg)](https://github.com/ewmew11/paystream/actions/workflows/ci.yml)

Event-driven payment processing built from **Rust** microservices that communicate through **Kafka**. Payments are checked for fraud and then settled in a **double-entry ledger** in Postgres. A read model rebuilds itself by replaying the event log.

```mermaid
flowchart LR
    client([Client]) -- "POST /payments<br/>Idempotency-Key" --> api[payment-api]
    api -- requested --> topic[(payment.events<br/>keyed by payer account)]
    topic -- requested --> fraud[fraud-detector]
    fraud -- fraud_checked --> topic
    topic -- "fraud_checked (approved)" --> ledger[ledger-service]
    ledger <--> pg[(Postgres<br/>double-entry ledger)]
    ledger -- "settled / declined" --> topic
    topic -- all events, replayed from offset 0 --> query[payment-query]
    topic -. undecodable or failing .-> dlq[(payment.events.dlq)]
```

## Services

| Service | Role | Port |
| --- | --- | --- |
| `payment-api` | Validates requests, enforces idempotency keys and publishes `requested` | 8080 |
| `fraud-detector` | Scores payments: amount, round sums, self-transfers and a sliding-window velocity check | — |
| `ledger-service` | Settles approved payments atomically in Postgres and publishes `settled` or `declined`. Serves balances | 8082 |
| `payment-query` | In-memory read model of every payment with a timeline. Rebuilt from Kafka on startup | 8081 |
| `common` (crate) | Event contract, Kafka helpers (retry and dead-letter queue), telemetry | — |

## Design decisions

**Partition by payer account.** Every event is keyed by `from_account`, so all events for one account land on the same partition, in order. Two things depend on this:
- The fraud detector's velocity window always sees every payment from an account, even with several instances running.
- The ledger processes each account's debits one at a time.

**At-least-once delivery with idempotent consumers.** Offsets are committed only after a message has been handled, so a crash leads to redelivery, never loss. Each consumer makes redelivery harmless in its own way:
- `ledger-service` treats `payment_id` as the primary key in `payments`. A redelivered event returns the stored outcome instead of moving money twice. If the publish after settlement fails, the retry re-sends that stored result.
- `payment-query` deduplicates on `event_id`.
- `payment-api` requires an `Idempotency-Key` header. Reusing a key with the same body returns the original payment; reusing it with a different body returns `409`.

**Money handling.**
- Amounts are `i64` minor units (cents) with an ISO currency code. Floats are never used for money.
- A settlement is a single Postgres transaction. It locks both account rows in a fixed order to avoid deadlocks, checks the balance and currency, and writes a debit and a credit that sum to zero.
- A `CHECK (balance_minor >= 0)` constraint backs up the application logic.
- `GET /ledger/check` verifies the invariant across the whole ledger.

**Failure handling.** A handler error is retried with exponential backoff. If it keeps failing, or if a message can't be decoded, it goes to `payment.events.dlq` with the error in a header, so one bad message can't block a partition.

**Fraud decisions use event time.** The velocity rule uses each event's `occurred_at`, not the wall clock. Replaying the topic therefore produces the same decisions.

**Event-sourced read model.** Each `payment-query` replica joins its own consumer group and reads from offset 0. It needs no database, rebuilds on restart, and scales out by adding replicas.

**Readiness waits for the replay.** Until the replay finishes, `payment-query` would serve a partial read model, so `GET /health` (the process is up) and `GET /ready` (the data is complete) are separate. `/ready` compares the consumer's position on each assigned partition with the partition's high watermark and returns `503` until all of them are caught up, then `200`. Both responses list the lag per partition. Readiness latches: after the first catch-up, lag from live traffic is reported but doesn't flip the replica back to `503`. The Compose healthcheck for `payment-query` uses `/ready`.

**Event-carried state.** Each event carries the payment details, so no consumer has to call another service for them.

## Run it

You need Docker. The first build compiles librdkafka, so it takes a few minutes.

```bash
git clone https://github.com/ewmew11/paystream && cd paystream
docker compose up -d --build && ./scripts/demo.sh
```

The demo script waits for the services to become healthy and polls until each payment reaches a final state, so it's safe to run straight after `up`.

The demo sends payments that cover each path through the system:

```
PAYMENT                                STATUS     DETAIL
01a223ab-46c5-7028-8257-439f43874fd1   settled    coffee: -
01a223ab-471b-73aa-b1c7-6cdd58c77f31   rejected   invoice 42: large amount, round amount
01a223ab-475e-737a-8f45-b25a455f2e95   declined   rent: insufficient funds
01a223ab-477e-73ca-a862-2030f27cb126   declined   wrong currency: currency mismatch: payment in USD, accounts in USD/EUR
01a223ab-479e-7036-ba75-8b8949231428   rejected   self: self-transfer
01a223ab-4810-715a-aabc-cb5df2378b54   settled    burst 4: velocity: 5 payments in 60s

Ledger check:
{"balanced":true,"entries":12,"net_minor":0,"unbalanced_payments":0}
```

Make a payment by hand:

```bash
curl -X POST localhost:8080/payments \
  -H 'content-type: application/json' -H "idempotency-key: $(uuidgen)" \
  -d '{"from_account":"acc_alice","to_account":"acc_bob","amount_minor":1250,"currency":"USD","description":"coffee"}'

curl localhost:8081/payments/<payment_id>   # status and timeline
curl localhost:8082/accounts/acc_bob        # balance and ledger entries
curl localhost:8081/stats                   # counts by status, settled volume
curl localhost:8081/ready                   # replay caught up? lag per partition
```

To browse topics and consumer groups, start Kafka UI with `docker compose --profile ui up -d` and open http://localhost:8090.

### Develop locally

```bash
docker compose up -d kafka kafka-init postgres
cargo run -p ledger-service     # and the other services, in separate terminals
```

## Tests

```bash
cargo test                      # unit tests only; no Postgres or Kafka needed
DATABASE_URL=postgres://paystream:paystream@localhost:55432/ledger cargo test   # plus the ledger tests against Postgres
```

- **Unit tests** cover the fraud rules, ledger checks, the projection, request validation, the event contract and the readiness decision (lag per partition, latching).
- **Ledger integration tests** (`services/ledger-service/tests/ledger_postgres.rs`) run `settle` against a real Postgres with `#[sqlx::test]`, which creates a throwaway database per test and applies the migrations. They check that a settlement moves money with legs summing to zero, that a redelivered `payment_id` returns the stored outcome without moving money twice, that insufficient funds declines with balances unchanged, and that many concurrent opposite transfers between the same two accounts all settle without a deadlock.
- `#[sqlx::test]` needs `DATABASE_URL` and a role allowed to create databases. Without it, `build.rs` compiles those tests out and `cargo test` lists one ignored placeholder, so a plain checkout passes. CI runs them against a Postgres 18 service container.
- **End to end**, CI runs `docker compose up` and the demo script, then asserts the ledger balances.

## Footprint

Measured on a 1-CPU, 1 GB Docker VM: each Rust service uses **3–5 MB** of RAM, while Kafka is capped at a 384 MB heap.

## Tech

Rust 2024 · Tokio · Axum · rdkafka (librdkafka) · SQLx · Postgres 18 · Apache Kafka 4 (KRaft, no ZooKeeper) · Docker Compose · GitHub Actions

## Roadmap

- [ ] Transactional outbox in `ledger-service` (write the event in the same database transaction)
- [ ] OpenTelemetry traces propagated through Kafka headers
- [ ] Schema Registry with Avro or Protobuf for the event contract
- [ ] Integration tests for the Kafka consumers (retry, dead-lettering) with Testcontainers

## License

MIT
