<div align="center">

# fault-tolerant-payment-service

### A wallet ledger that keeps money consistent.

[![CI](https://github.com/nnviet06/fault-tolerant-payment-service/actions/workflows/ci.yml/badge.svg)](https://github.com/nnviet06/fault-tolerant-payment-service/actions/workflows/ci.yml)
![Java](https://img.shields.io/badge/Java-21-ED8B00?logo=openjdk&logoColor=white)
![Spring Boot](https://img.shields.io/badge/Spring_Boot-4.2-6DB33F?logo=springboot&logoColor=white)
![Kafka](https://img.shields.io/badge/Kafka-4.4-231F20?logo=apachekafka&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-17-4169E1?logo=postgresql&logoColor=white)
![Redis](https://img.shields.io/badge/Redis-7-DC382D?logo=redis&logoColor=white)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

[Overview](#overview) · [Quick start](#quick-start) · [How it works](#how-it-works) · [Torture suite](#torture-suite) · [Measured](#measured) · [Roadmap](#roadmap) · [Design](docs/technical-design.md)

</div>

## Overview

A fault-tolerant payment service. On the surface it does simple things: deposit,
withdraw, transfer, and hold money for a later payment. The real work is
underneath, in what happens to each payment when something goes wrong.

Each payment is atomic and idempotent: concurrent requests, client retries and
crashes cannot charge twice or leave a balance half updated. Every payment is
recorded in an append-only ledger, with a hash chain to detect edits.

These are the problems it handles. Each one is reproduced by an automated test
against the running service, on every push:

| What can go wrong | How it is handled |
|---|---|
| **Race condition**: many withdrawals at once spend more than the balance | Lock the wallet row, so they are checked one by one |
| **Deadlock**: two opposite transfers (A→B, B→A) wait for each other | Always lock the two wallets in the same order |
| **Duplicate request**: a client retry charges twice | Save an idempotency key in the same transaction as the payment |
| **Cache outage**: Redis goes down | Use Redis only as a cache; Postgres decides |
| **Lost event**: the service crashes after a payment, before sending its event | Save the event with the payment (outbox) and send it after restart |
| **Duplicate event**: the service crashes after sending an event, before marking it as sent | Send it again with the same id, so consumers can drop the copy |
| **Broker outage**: Kafka goes down, or sending an event hangs | Keep accepting payments; events wait in the outbox and are retried |
| **Poison message**: one event that always fails blocks the others | Retry it with longer waits, then set it aside |
| A hold is paid and expires at the same moment | Allow only one status change per hold |
| **Tampering**: someone edits a past payment in the database | Link each wallet's ledger entries in a hash chain, so edits show up |
| **Data drift**: a balance no longer matches its history | Rebuild every balance from the ledger and compare |

Amounts are whole numbers of the smallest currency unit (like cents), never
floating point.

## Quick start

Needs Java 21, Maven and Docker.

```bash
docker compose up -d          # Postgres :5432, Redis :6379, Kafka :9092
mvn package
java -jar target/fault-tolerant-payment-service-2.0.1.jar   # :8080
```

In a container, start it with `docker run --stop-timeout 10`, so that a stop can
wait for running requests. If Docker kills it sooner, unfinished transactions
are rolled back.

### Try it: a retry that does not charge twice

Say a client deposits 5000, loses the connection, and sends the same request
again. Both requests carry the same `Idempotency-Key`, so the service knows they
are one payment. The script below creates a wallet, sends the deposit twice, and
reads the balance. Pick your system:

<details>
<summary><b>Linux and macOS</b></summary>

Needs [jq](https://jqlang.org).

```bash
URL=http://localhost:8080

# 1. create a wallet and keep its id
WALLET=$(curl -s -X POST $URL/wallets -H 'Content-Type: application/json' \
  -d '{"ownerName":"alice"}' | jq -r .id)

# 2. send the same deposit twice, with the same key
for i in 1 2; do
  curl -s -X POST $URL/deposits -H 'Content-Type: application/json' \
    -H "Idempotency-Key: deposit-$WALLET" \
    -d "{\"walletId\":\"$WALLET\",\"amount\":5000}" | jq
done

# 3. read the balance
curl -s $URL/wallets/$WALLET | jq
```

</details>

<details>
<summary><b>Windows (PowerShell)</b></summary>

```powershell
$url = "http://localhost:8080"

# 1. create a wallet and keep its id
$wallet = (Invoke-RestMethod -Method Post "$url/wallets" `
  -ContentType "application/json" -Body '{"ownerName":"alice"}').id

# 2. send the same deposit twice, with the same key
$body = @{ walletId = $wallet; amount = 5000 } | ConvertTo-Json
1..2 | ForEach-Object {
  Invoke-RestMethod -Method Post "$url/deposits" -ContentType "application/json" `
    -Headers @{ "Idempotency-Key" = "deposit-$wallet" } -Body $body | ConvertTo-Json
}

# 3. read the balance
Invoke-RestMethod "$url/wallets/$wallet" | ConvertTo-Json
```

</details>

Both deposits get the same answer, and the balance is **5000, not 10000**.

Events go to the log by default. To send them to the `payment-events` topic in
Kafka, set the environment variable `PUBLISHER=kafka` before starting the service.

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
    O -.->|"relay, every 250 ms"| P["Kafka, file or log"]
```

The relay sends events after the commit, outside the transaction. If Kafka is
down, payments continue and events wait in the outbox. With default settings it
sends up to 200 events per second; beyond that, events go out late.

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

The sweeper expires overdue holds in batches of up to 100 and rests between batches, so
transfers keep running. After an outage, 10,000 overdue holds clear in about a minute or
less.

<details>
<summary><b>Repository map</b></summary>

```
src/main/java/com/nnviet/payment/
├── common/db/Tx         the only transaction boundary (plain JDBC)
├── common/idempotency/  claim-or-replay in Postgres, Redis fast path
├── common/chaos/        hard-kill points for the torture suite
├── wallet/              create and read wallets; never moves money
├── ledger/              workflows (one op = one txn) composed of small tasks
└── outbox/              same-transaction writer, relay, publishers (Kafka, file, log)
src/test/.../torture/    14 scenarios against the real jar
src/test/.../http/       API responses compared with version 1.0.0
tools/                   load, restart and hold expiry benchmarks
```

</details>

## Torture suite

```bash
docker compose up -d
mvn -Ptorture verify          # wipes all tables and Redis: dev stores only
```

Each scenario runs the service jar as a subprocess, attacks it (races, retries,
`Runtime.halt` at a named point, a stopped Kafka broker), then checks invariants
in Postgres and in the published events. CI runs all 14 on every push and PR.
Report: `target/torture-report.md`.

## Measured

One laptop (i7-11800H, 8 cores) running service, Postgres, and Redis. Details:
[benchmark-report.md](docs/benchmark-report.md).

| What | Result | Condition |
|---|---|---|
| Committed transfers, 1000 wallets | **~1390 tps median** (1238–1395), 0 errors | 32 clients, 5 runs |
| Committed transfers, 20 wallets | **~730 tps median** (707–753), 0 errors | 32 clients, 5 runs |
| Double-spend race | **0 violations** | 100 concurrent withdrawals |
| Clearing 10,000 overdue holds, 1000 wallets | **~34 s median** (34–39) | 32 clients sending transfers, 5 runs |
| Clearing 10,000 overdue holds, 20 wallets | **~40 s median** (33–45) | 32 clients sending transfers, 5 runs |
| Pending event after a crash | **~30 ms median** (1–53 ms) after restart | First version, 20 restarts, crash before the relay picks the event up |

The transfer numbers were measured after the move to Spring Boot but before the
switch to Java 21; only the hold sweeper has changed since. Moving from
Vert.x to Spring Boot showed no slowdown
([comparison](docs/benchmark-report.md#move-to-spring-boot)).

Two earlier changes raised throughput (1000 wallets, median and range of 5 runs):

| Change | Before, tps | After, tps |
|---|---|---|
| One hash chain per wallet, instead of one global chain that every transfer had to lock ([#4](https://github.com/nnviet06/fault-tolerant-payment-service/issues/4)) | 232 (200–322) | 939 (872–978) |
| 9 database calls per transfer, instead of 12 ([#11](https://github.com/nnviet06/fault-tolerant-payment-service/issues/11)) | 890 (759–962) | 1112 (815–1284) |

Each row compares two versions in the same session, so the numbers do not line up
with each other or with the table above. The second gain is less certain: its
before and after ranges overlap, although the new version was faster in all 5
rounds.

Expiring holds in batches shortened the time to clear 10,000 overdue holds
([#29](https://github.com/nnviet06/fault-tolerant-payment-service/issues/29), median and range):

| Wallets | Before, 3 runs | After, 5 runs |
|---|---|---|
| 1000 | 247 s (246–252) | 34 s (34–39) |
| 20 | 378 s (367–388) | 40 s (33–45) |

## Roadmap

```mermaid
flowchart LR
    B["Baseline<br/>9/9 torture"]:::done --> CI["CI on every PR<br/>(#1)"]:::done --> BM["Find the bottleneck<br/>(#2)"]:::done --> SH["Per-wallet hash chains<br/>(#4)"]:::done --> DB["Fewer DB calls<br/>per transfer (#11)"]:::done
    CI --> OV["Reject balance overflow<br/>(#7)"]:::done
    CI --> RH["Harden outbox relay<br/>(#9, #10)"]:::done --> K["Kafka publisher<br/>(#20, #21)"]:::done --> SB["Move to Spring Boot<br/>(#16)"]:::done --> HX["Measure hold expiry<br/>backlog (#8)"]:::done --> HF["Faster hold expiry<br/>(#29)"]:::done
    classDef done fill:#2da44e,color:#fff,stroke:#2da44e
```

| Milestone | Goal | Status |
|---|---|---|
| 1. Find the throughput ceiling, then remove it | CI runs all 9 scenarios ([#1](https://github.com/nnviet06/fault-tolerant-payment-service/issues/1)); find the limit ([#2](https://github.com/nnviet06/fault-tolerant-payment-service/issues/2)); per-wallet hash chains ([#4](https://github.com/nnviet06/fault-tolerant-payment-service/issues/4)) | done |
| 2. Harden the write path and outbox | reject balance overflow ([#7](https://github.com/nnviet06/fault-tolerant-payment-service/issues/7)), cut database calls per transfer ([#11](https://github.com/nnviet06/fault-tolerant-payment-service/issues/11)), keep a slow publisher from stalling the outbox ([#9](https://github.com/nnviet06/fault-tolerant-payment-service/issues/9)), set aside events that keep failing ([#10](https://github.com/nnviet06/fault-tolerant-payment-service/issues/10)) | done |
| 3. Real broker | send events to Kafka ([#20](https://github.com/nnviet06/fault-tolerant-payment-service/issues/20)), survive a broker outage ([#21](https://github.com/nnviet06/fault-tolerant-payment-service/issues/21)) | done |
| 4. Spring Boot | move from Vert.x with all 14 scenarios still passing ([#16](https://github.com/nnviet06/fault-tolerant-payment-service/issues/16)), measure the hold expiry backlog after an outage ([#8](https://github.com/nnviet06/fault-tolerant-payment-service/issues/8)), then clear it faster ([#29](https://github.com/nnviet06/fault-tolerant-payment-service/issues/29)) | done |

Out of scope on purpose: auth, frontend, multi-currency, fraud scoring, fees.
Full list in [technical-design.md](docs/technical-design.md#out-of-scope).

## Docs

- [business-flows.md](docs/business-flows.md): what it does, in domain terms
- [technical-design.md](docs/technical-design.md): how it is built and why
- [benchmark-report.md](docs/benchmark-report.md): every number, with method and reproduce steps

## License

[MIT](LICENSE)
