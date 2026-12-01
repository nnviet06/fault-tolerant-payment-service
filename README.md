<div align="center">

# fault-tolerant-payment-service

### A wallet ledger that keeps money consistent.

[![CI](https://github.com/nnviet06/fault-tolerant-payment-service/actions/workflows/ci.yml/badge.svg)](https://github.com/nnviet06/fault-tolerant-payment-service/actions/workflows/ci.yml)
![Java](https://img.shields.io/badge/Java-17-ED8B00?logo=openjdk&logoColor=white)
![Vert.x](https://img.shields.io/badge/Vert.x-4.5-782A90?logo=eclipsevertdotx&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-17-4169E1?logo=postgresql&logoColor=white)
![Redis](https://img.shields.io/badge/Redis-7-DC382D?logo=redis&logoColor=white)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

[Overview](#overview) · [Quick start](#quick-start) · [How it works](#how-it-works) · [Torture suite](#torture-suite) · [Measured](#measured) · [Roadmap](#roadmap) · [Design](docs/technical-design.md)

</div>

## Overview

A small wallet service built around one question: what happens when many requests hit the same balance at the same instant, or the service crashes halfway through a payment? It supports deposits, withdrawals, transfers and holds, and records every movement in an append-only ledger that can detect tampering.

It has few features on purpose. The work is in keeping money correct when requests race, retry, or crash. Each failure below is reproduced against the real jar by a torture scenario, and CI runs all of them on every push:

| Failure | Defense | Result |
|---|---|---|
| 100 withdrawals race, funds for 10 | `SELECT ... FOR UPDATE` + `CHECK (balance >= 0)` | 10 succeed, 90 refused, balance 0 |
| A→B and B→A at once | lock both wallets in UUID order | 100/100 succeed, no deadlock |
| Client retries 100× | idempotency key claimed inside the money transaction | applied once |
| Redis down during retries | Postgres is the authority, Redis only a cache | still applied once |
| Crash after commit, before publish | transactional outbox | event published after restart |
| Crash after publish, before mark | at-least-once relay + dedup on `event_id` | delivered 2×, applied 1× |
| Hold commit races TTL expiry | one compare-and-set on hold status | one winner per hold |
| Ledger row edited in the DB | SHA-256 hash chain | broken `seq` reported |
| Balances drift from history | append-only ledger | all balances rebuilt from it |

Money is `long` minor units end to end. No floating point.

## Quick start

```bash
docker compose up -d          # Postgres :5432, Redis :6379
mvn package
java -jar target/fault-tolerant-payment-service-0.1.0-SNAPSHOT.jar   # :8080
```

Deposit twice with the same key; it applies once:

```bash
W=$(curl -s -X POST localhost:8080/wallets -H 'Content-Type: application/json' \
      -d '{"ownerName":"alice"}' | jq -r .id)

for i in 1 2; do
  curl -s -X POST localhost:8080/deposits -H 'Content-Type: application/json' \
    -H 'Idempotency-Key: dep-1' -d "{\"walletId\":\"$W\",\"amount\":5000}"; echo
done

curl -s localhost:8080/wallets/$W       # balance 5000, not 10000
```

<details>
<summary><b>HTTP surface</b></summary>

| Endpoint | Body | Idempotency-Key |
|---|---|:---:|
| `POST /wallets` | `ownerName` | |
| `GET /wallets/:id` | | |
| `POST /deposits`, `/withdrawals` | `walletId`, `amount` | ✓ |
| `POST /transfers` | `fromWalletId`, `toWalletId`, `amount` | ✓ |
| `POST /holds` | `walletId`, `amount`, `ttlSeconds` | ✓ |
| `POST /holds/:id/commit` | `destinationWalletId` | ✓ |
| `POST /holds/:id/rollback` | | ✓ |
| `GET /ledger/entries?walletId=&limit=` | | |
| `GET /ledger/verify` | | |
| `GET /health` | | |

Errors: `{"error":{"code","message"}}`. Invalid input `400` (including a credit that would
overflow a balance), wallet not found `404`, hold not active `409`, insufficient funds or a
reused key with different data `422`.

</details>

## How it works

One money request = one Postgres transaction:

```mermaid
flowchart LR
    C(["Client"]) -->|"POST + Idempotency-Key"| R{"Redis hit?"}
    R -->|yes| RP(["Replay stored response"])
    R -->|no| A
    subgraph TX["One Postgres transaction"]
        direction TB
        A["1 Claim idempotency key"] --> B["2 Lock wallets FOR UPDATE<br/>in UUID order"]
        B --> V["3 Validate"]
        V --> L["4 Write ledger row + SHA-256 link,<br/>update balances"]
        L --> O["5 Insert outbox event<br/>+ store response"]
    end
    A -->|"key already taken"| RP
    O -->|commit| OK(["201"])
    O -.->|"relay, every 250 ms"| P["EventPublisher"]
```

A hold reserves money without moving it. Only commit writes a ledger entry, and
every transition goes through one compare-and-set on `status = 'ACTIVE'`:

```mermaid
stateDiagram-v2
    direction LR
    [*] --> ACTIVE: create (reserve)
    ACTIVE --> COMMITTED: commit (money moves)
    ACTIVE --> ROLLED_BACK: rollback
    ACTIVE --> EXPIRED: TTL sweeper
```

<details>
<summary><b>Repository map</b></summary>

```
src/main/java/com/nnviet/payment/
├── common/db/Tx         the only transaction boundary (JDBC on a worker pool)
├── common/idempotency/  claim-or-replay in Postgres, Redis fast path
├── common/chaos/        hard-kill points for the torture suite
├── wallet/              create and read wallets; never moves money
├── ledger/              workflows (one op = one txn) composed of small tasks
└── outbox/              same-transaction writer, relay, publisher port
src/test/.../torture/    9 scenarios against the real jar
tools/                   load and restart benchmarks
```

</details>

## Torture suite

```bash
docker compose up -d
mvn -Ptorture verify          # wipes all tables and Redis: dev stores only
```

Each scenario runs the shaded jar as a subprocess, attacks it (races, retries,
`Runtime.halt` at a named point), then checks invariants in Postgres.
CI runs all 9 on every push and PR. Report: `target/torture-report.md`.

## Measured

One laptop (i7-11800H, 8 cores) running service, Postgres, and Redis. Details:
[benchmark-report.md](docs/benchmark-report.md).

| What | Result | Condition |
|---|---|---|
| Committed transfers, 1000 wallets | **~1110 tps median** (815–1284), 0 errors | 32 clients, 5 runs |
| Committed transfers, 20 wallets | **~610 tps median** (497–626), 0 errors | 32 clients, 5 runs |
| Double-spend race | **0 violations** | 100 concurrent withdrawals |
| Pending event after a crash | **~30 ms median** (1–53 ms) after restart | 20 restarts, bounded by the 250 ms relay poll |

How throughput got here: a global ledger lock capped transfers at roughly
200–320 tps (#2). Per-wallet hash chains raised it to 870–980 tps at 1000
wallets (#4). Cutting database calls per transfer from 12 to 9 (#11) raised
the median another 25%, though its pre-set pass criterion was not met at 1000
wallets (Phase F explains why the change was kept). Details:
[benchmark-report.md](docs/benchmark-report.md), Phases D–F.

## Roadmap

```mermaid
flowchart LR
    B["Baseline<br/>9/9 torture"]:::done --> CI["CI on every PR<br/>(#1)"]:::done --> BM["Find the bottleneck<br/>(#2)"]:::done --> SH["Per-wallet hash chains<br/>(#4)"]:::done --> DB["Fewer DB calls<br/>per transfer (#11)"]:::done
    CI --> OV["Reject balance overflow<br/>(#7)"]:::done
    CI --> RH["Harden outbox relay<br/>(#9, #10)"] --> K["Kafka behind<br/>EventPublisher"]
    CI --> HX["Measure hold expiry<br/>backlog (#8)"]
    classDef done fill:#2da44e,color:#fff,stroke:#2da44e
```

| Milestone | Goal | Status |
|---|---|---|
| 1. Find the throughput ceiling, then remove it | CI runs all 9 scenarios ([#1](https://github.com/nnviet06/fault-tolerant-payment-service/issues/1)); find the limit ([#2](https://github.com/nnviet06/fault-tolerant-payment-service/issues/2)); per-wallet hash chains ([#4](https://github.com/nnviet06/fault-tolerant-payment-service/issues/4)) | done |
| 2. Harden the write path, outbox and holds | reject balance overflow ([#7](https://github.com/nnviet06/fault-tolerant-payment-service/issues/7)) and cut database calls per transfer ([#11](https://github.com/nnviet06/fault-tolerant-payment-service/issues/11)): done. Keep a slow publisher from stalling the outbox ([#9](https://github.com/nnviet06/fault-tolerant-payment-service/issues/9)), set aside events that keep failing ([#10](https://github.com/nnviet06/fault-tolerant-payment-service/issues/10)), measure the hold expiry backlog after an outage ([#8](https://github.com/nnviet06/fault-tolerant-payment-service/issues/8)) | in progress |
| 3. Real broker | Kafka adapter behind the event publisher, dedup proven against it | planned |

Out of scope on purpose: auth, frontend, multi-currency, fraud scoring, fees.
Full list in [technical-design.md](docs/technical-design.md#out-of-scope-deliberate).

## Docs

- [business-flows.md](docs/business-flows.md): what it does, in domain terms
- [technical-design.md](docs/technical-design.md): how it is built and why
- [benchmark-report.md](docs/benchmark-report.md): every number, with method and reproduce steps

## License

[MIT](LICENSE)
