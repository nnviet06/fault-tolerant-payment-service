# Changelog

Notable changes, newest first. Each entry links to the issue that explains the
problem behind it. Housekeeping commits (README edits, templates, gitignore)
are left out.

## Planned

- Move from Vert.x to Spring Boot ([#16]).
- Measure the hold expiry backlog after an outage ([#8]).

## 12/2026 — Broker outage handling ([#21])

- Fixed healthy events being set aside during long broker outages by counting only
  failures caused by the event itself.

## 12/2026 — Kafka publisher ([#20])

- Implemented Kafka in the event publisher, Docker Compose and CI tests.
- Added two torture scenarios for Kafka: broker outage and crash after publishing.

## 12/2026 — Retry limit for failing events ([#10])

- Fixed one failing event blocking the events behind it by adding exponential
  backoff and a limit of 20 failures per event.
- Added a torture scenario for failing events.

## 12/2026 — Outbox publish timeout ([#9])

- Fixed a stuck publisher blocking the outbox by publishing outside the database
  transaction, with a lease on each event and a 5-second timeout.
- Added two torture scenarios for stuck and failing publishers.

## 12/2026 — Fewer database calls per transfer ([#11])

- Reduced database calls per transfer from 12 to 9 by reading the chain head with
  the wallet lock and updating it together with the balance.
- Increased median throughput by ~25% (1000 wallets) and ~58% (20 wallets), see the
  [benchmark report](docs/benchmark-report.md#fewer-database-calls-per-transfer).

## 11/2026 — Reject balance overflow ([#7])

- Fixed a server error on balance overflow by checking the new balance before
  writing, now returns `400`.

## 11/2026 — Automated tests in CI ([#1])

- Added CI with GitHub Actions to run unit tests and torture scenarios on every
  push and pull request.
- Added a check that fails the build when the database is missing.

## 11/2026 — Higher throughput with per-wallet hash chains ([#4])

- Increased median throughput from ~230 to ~940 tps (1000 wallets) and from ~230
  to ~380 tps (20 wallets) by replacing the global hash chain and its lock with
  one chain per wallet.
- Changed the database schema, local databases must be recreated.

## 11/2026 — Throughput bottleneck analysis ([#2])

- Identified the global ledger lock as the bottleneck by timing each step of a
  transfer and benchmarking with the lock removed.
- Added step timers and a benchmark runner.

## 07/2026 — Benchmark report

- Added benchmark tools and a report with the first results.

## 07/2026 — Baseline

- Implemented wallets, deposits, withdrawals, transfers and holds, using row locks
  to prevent double-spending.
- Implemented an append-only ledger with a SHA-256 hash chain to detect tampering.
- Implemented idempotent requests with keys stored in Postgres and cached in Redis.
- Implemented a transactional outbox to keep events through a crash.
- Added 9 torture scenarios.

## 05/2026 — Project setup

- Set up Maven with Vert.x, Mutiny and Logback.
- Set up Docker Compose for Postgres and Redis.

[#1]: https://github.com/nnviet06/fault-tolerant-payment-service/issues/1
[#2]: https://github.com/nnviet06/fault-tolerant-payment-service/issues/2
[#4]: https://github.com/nnviet06/fault-tolerant-payment-service/issues/4
[#7]: https://github.com/nnviet06/fault-tolerant-payment-service/issues/7
[#8]: https://github.com/nnviet06/fault-tolerant-payment-service/issues/8
[#9]: https://github.com/nnviet06/fault-tolerant-payment-service/issues/9
[#10]: https://github.com/nnviet06/fault-tolerant-payment-service/issues/10
[#11]: https://github.com/nnviet06/fault-tolerant-payment-service/issues/11
[#16]: https://github.com/nnviet06/fault-tolerant-payment-service/issues/16
[#20]: https://github.com/nnviet06/fault-tolerant-payment-service/issues/20
[#21]: https://github.com/nnviet06/fault-tolerant-payment-service/issues/21
