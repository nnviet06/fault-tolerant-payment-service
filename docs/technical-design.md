# Technical Design

How the service is built and why. For what it does in domain terms, see
[business-flows.md](business-flows.md); for the HTTP API, see the
[README](../README.md).

Stack: Java 17, Vert.x 4.5 with Mutiny, blocking JDBC (HikariCP), PostgreSQL
17, Redis 7, Maven. Kafka is planned behind the event publisher interface.

## Failures and their defenses

Each row is reproduced by a named torture scenario (`mvn -Ptorture verify`)
or test.

| Failure | Defense | Proven by |
|---|---|---|
| Concurrent withdrawals overspend | Wallet row lock (`SELECT ... FOR UPDATE`); `CHECK (balance >= 0)` as last line | `double-spend-100-concurrent` |
| Crossed transfers deadlock (A→B and B→A) | Both wallets locked in UUID order | `transfer-deadlock-crossfire` |
| Client retries apply twice | Idempotency key claimed inside the money transaction; unique key on ledger rows as a second guard | `retry-storm` |
| Redis down or flushed | Postgres decides; Redis only caches finished responses | `redis-blackout-retry-storm` |
| Crash between commit and publish | Transactional outbox: the event commits with the movement | `kill-after-commit-before-publish` |
| Crash between publish and mark-as-sent | At-least-once relay; consumers dedup on event id | `kill-after-publish-before-mark` |
| Hold committed and expired at once | One compare-and-set on hold status: one winner | `commit-vs-expiry-race` |
| Recorded history edited in the database | Per-wallet SHA-256 hash chains, checked by `GET /ledger/verify` | `tamper-evidence` |
| Balances drift from history | Every balance can be rebuilt from the append-only ledger | `ledger-replay-audit` |
| Credit pushes a balance past the 64-bit limit | Checked against the locked balance before any write; `400`, nothing written | `CreditOverflowTest` |
| Code bug breaks a money rule | Schema `CHECK` constraints abort the commit | `LedgerRepositoryTest` |

Fault tolerance is a property of the transaction boundary, the locking order,
the outbox and the schema constraints, not a separate module.

## Transactions and threading

One money request is one Postgres transaction on one connection: the
idempotency claim, the balance changes, the ledger row, the outbox event and
the stored response commit together or not at all.

HTTP and timers run on Vert.x event loops. Database work runs on a worker pool
with one thread per connection, so requests queue for a worker rather than for
a connection: waiting for a worker is waiting for a connection. Blocking JDBC
is used instead of a reactive driver on purpose, so the transaction scope
stays explicit.

## Schema (5 tables)

- **wallets**: balance, held amount, and the head of the wallet's hash chain.
  Constraints: balance ≥ 0, held ≥ 0, balance ≥ held.
- **ledger_entries**: append-only. One row is one balanced movement, with the
  debit and credit wallet on the same row (an empty side is the outside world).
- **holds**: reservations, the one mutable money table. Expiry uses the
  database clock.
- **outbox**: events waiting to be published, each with a unique event id.
- **idempotency_keys**: claimed keys with their request hash and stored response.

Money is a 64-bit integer of minor units everywhere. The schema is applied at
boot; there is no migration tool.

## Locking

Every movement locks its wallet rows first. Operations on two wallets lock
them in UUID order, so crossed transfers queue instead of deadlocking.

- Rejected: optimistic versioning. A 100-way race turns into a retry storm.
- Rejected: SERIALIZABLE. Every transaction would need a retry wrapper.

## Writing a movement

After locking and validating, one step writes the movement: the ledger row,
then for each wallet one update that changes the balance and advances the
wallet's chain head. The ledger row and both balance changes come from the
same amount in the same step, so they cannot disagree. A credit that would
pass the 64-bit limit is refused before anything is written.

A transfer makes 9 database calls (benchmark report, Phase F).

## Idempotency

Every money request carries an `Idempotency-Key`. The request hash is built
from the parsed parameters, so JSON key order does not matter.

1. A finished response cached in Redis is replayed at once.
2. Otherwise the key is claimed as the first step of the money transaction.
   The winner runs the operation and stores its response before commit. A
   concurrent duplicate waits for the winner, then replays its response. The
   same key with a different request is refused (`422`).
3. A crash before commit undoes the claim and the movement together. A failed
   request stores nothing, so its retry runs again.

Redis caches finished responses only, never balances. Postgres is the
authority, so losing Redis costs speed, not correctness.

## Transactional outbox

Each event is inserted in the same transaction as its movement. A relay polls
every 250 ms, publishes pending events and marks them sent. A crash in between
leaves them pending, so they are published again after restart: delivery is
at-least-once and consumers dedup on the event id. The publisher is a
pluggable interface (log and file publishers today).

Known gap: a slow or always-failing publisher can stall the relay (#9, #10).

## Holds

A hold raises the wallet's held amount and writes no ledger row: a
reservation is not a movement. Commit is the movement and writes one row.
Commit, rollback and expiry all go through one compare-and-set on the hold's
status, so only one of them can win. A sweeper expires overdue holds every
second.

## Hash chains

Every wallet has its own hash chain. Each ledger row links to the previous row
of every wallet it touches, so a transfer sits in two chains. Changing any
recorded field breaks those chains, and `GET /ledger/verify` points at the row.

The wallet row lock that prevents double-spend also keeps each chain in
order, so no global lock is needed. The chain head lives on the wallet row: it
is read with the lock and advanced in the same update as the balance. That
update only succeeds if no other transaction moved the head first, which stops
two rows from taking the same place in a chain.

Before #4 there was one global chain behind one lock, which #2 showed was the
throughput limit (benchmark report, Phases D–E).

**Limits.**
- Deleting a wallet's newest rows is caught only if the wallet row is left
  alone. Someone with full database access can hide the deletion.
- Entries are ordered per wallet, not globally.
- This is tamper evidence, not tamper proofing.

## Chaos points

For tests only: when `CHAOS_HALT_AT` names a point, the process hard-kills
itself there (after commit, or after publish before mark-as-sent). This makes
the two crash windows reproducible on demand.

## Code structure

- A workflow is one business operation in one transaction: lock wallets →
  validate → write the movement → write the outbox event. Tasks are the small,
  separately tested steps it uses.
- Packages are feature-first (`wallet/`, `ledger/`, `outbox/`), with shared
  mechanisms under `common/`.

## Out of scope

Auth, frontend, multi-currency, fraud/risk, migration tooling,
metrics/tracing, rate limiting, pagination, multi-instance setups, idempotency
key cleanup, exactly-once delivery, partial hold captures, fees.
