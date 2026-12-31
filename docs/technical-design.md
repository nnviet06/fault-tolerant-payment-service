# Technical Design

How the service is built and why. For what it does in domain terms, see
[business-flows.md](business-flows.md); for the HTTP API, see the
[README](../README.md).

Stack: Java 21, Spring Boot 4.2 (Spring MVC on Tomcat), plain JDBC (HikariCP),
PostgreSQL 17, Redis 7, Kafka 4.4 (plain client), Maven.

## Failure handling

Each row is reproduced by a torture scenario (`mvn -Ptorture verify`) or a unit
test.

| What can go wrong | How it is handled | Test |
|---|---|---|
| **Race condition**: many withdrawals at once overspend a wallet | Row lock on the wallet (`SELECT ... FOR UPDATE`), with `CHECK (balance >= 0)` as a backstop | `double-spend-100-concurrent` |
| **Deadlock**: two opposite transfers (A→B, B→A) wait for each other | Lock both wallets in UUID order | `transfer-deadlock-crossfire` |
| **Duplicate request**: a client retry applies twice | Idempotency key claimed in the payment's transaction, with a unique key on the ledger as a backstop | `retry-storm` |
| **Cache outage**: Redis is down or flushed | Postgres decides; Redis only caches finished responses | `redis-blackout-retry-storm` |
| **Lost event**: crash after commit, before publishing | Transactional outbox: the event commits with the payment | `kill-after-commit-before-publish` |
| **Duplicate event**: crash after publishing, before marking it sent | At-least-once delivery; consumers dedup on the event id | `kill-after-publish-before-mark` (file and Kafka) |
| **Broker outage**: Kafka goes down | Events wait in the outbox and are retried until Kafka is back | `kafka-broker-outage` |
| **Stuck publisher**: a publish never returns | Publish outside the transaction, with a timeout | `hanging-publisher` |
| **Temporary publish failure** | Count each try, then retry after a wait | `failing-publisher` |
| **Poison message**: one event always fails | Exponential backoff, then set aside after 20 failures | `poison-event` |
| A hold is committed and expires at the same moment | Compare-and-set on the hold status, so only one wins | `commit-vs-expiry-race` |
| **Tampering**: recorded history is edited in the database | SHA-256 hash chain per wallet, checked by `GET /ledger/verify` | `tamper-evidence` |
| **Data drift**: a balance no longer matches its history | Rebuild every balance from the append-only ledger and compare | `ledger-replay-audit` |
| **Integer overflow**: a credit passes the 64-bit limit | Check the new balance before writing, return `400` | `CreditOverflowTest` |
| A code bug skips the balance check | `CHECK` constraints in the schema abort the transaction | `LedgerRepositoryTest` |

## Transactions and threads

One money request is one Postgres transaction. The idempotency key, balances,
ledger row, outbox event and stored response commit together or not at all.

- Each request runs on one Tomcat thread from start to end. There are 32 threads
  for 16 database connections, because a thread waiting for Redis holds no
  connection.
- The outbox relay and the hold sweeper have one thread each, so a slow publish
  never delays hold expiry. A run is skipped while the previous one is still going.
- Publishing runs on its own small pool, so a stuck publisher holds no database
  connection.

Spring handles HTTP, startup and shutdown, but not transactions. Plain JDBC keeps
the start and end of each transaction easy to see in the code.

Version 1.x ran on Vert.x. Its event loops brought no benefit, because the work is
blocking JDBC, and they needed an extra worker pool
([#16](https://github.com/nnviet06/fault-tolerant-payment-service/issues/16)).

**Limits.**
- A client that sends its request very slowly holds one of the 32 threads.
- If Redis hangs instead of failing, each request waits 250 ms for it, which limits
  the service to about 128 payments per second.

## Schema

Five tables, applied at boot. There is no migration tool.

| Table | Holds |
|---|---|
| `wallets` | Balance, held amount, and the latest hash of the wallet's chain |
| `ledger_entries` | One append-only row per movement, with both the debit and the credit wallet; an empty side means money from or to the outside |
| `holds` | Reservations and their status |
| `outbox` | Events, their tries, and whether they were sent or set aside |
| `idempotency_keys` | Claimed keys, with the request hash and stored response |

Amounts are 64-bit integers in the smallest currency unit. Constraints keep
balance ≥ 0, held ≥ 0 and balance ≥ held.

## Locking

Every movement locks its wallet rows first, in UUID order when there are two.

Alternatives rejected:
- **Optimistic locking:** under heavy contention most attempts fail and retry.
- **`SERIALIZABLE` isolation:** every transaction would need retry handling.

## Ledger

One movement is one row holding both wallets, instead of the classic pair of
debit and credit rows, so an unbalanced movement cannot exist.

The ledger row and the balance changes are written in one step from the same
amount, so they cannot disagree. A transfer makes 9 database calls in total.

**Hash chain.** Each wallet has its own chain: every ledger row stores the hash
of the previous row of each wallet it touches, so a transfer belongs to two
chains. Editing a recorded row breaks the chain, and `GET /ledger/verify` reports
where.

The wallet row lock also keeps the chain in order, so no extra lock is needed.
The latest hash is stored on the wallet row and updated with the balance, using a
compare-and-set so two rows cannot take the same place. An earlier version used
one global chain, whose lock limited throughput
([#4](https://github.com/nnviet06/fault-tolerant-payment-service/issues/4)).

**Limits.**
- The hashes use no secret key. Someone with full database access can edit or
  delete rows, rebuild the affected hashes and wallet rows, and go undetected.
- Entries are ordered per wallet, not globally.

## Idempotency

Every money request carries an `Idempotency-Key`.

1. If Redis has the finished response, replay it.
2. Otherwise, claim the key in Postgres as the first step of the transaction, run
   the operation, and store the response before commit.
3. A duplicate arriving meanwhile waits for the first request, then replays its
   response.

Reusing a key with different data returns `422`. The comparison uses the parsed
parameters, so JSON key order does not matter. A failed request stores nothing,
so it can be retried with the same key.

Postgres is the authority because a lost key would let a retry charge twice.
Losing Redis costs speed, not correctness.

## Transactional outbox

Each event is saved in the same transaction as its payment. A relay sends it
afterwards, in four steps:

1. **Claim:** every 250 ms, lease up to 50 unsent events for 30 s.
2. **Count:** record the try and renew the lease before each publish.
3. **Publish:** send the event with no transaction open, with a 5 s timeout.
4. **Mark:** record the event as sent.

A crash before step 4 leaves the event unsent. It is claimed again when its lease
ends, so delivery is at-least-once and consumers dedup on the event id.

**Failed publishes** are retried with exponential backoff, from 1 s up to 5 min.
The cause decides when to stop:

| Cause | Example | What happens |
|---|---|---|
| The event itself | Too large, cannot be serialized | Set aside after 20 failures: kept in the table, no longer retried |
| Anything else | Broker down, timeout, wrong credentials | Retried until sent, with a warning logged on each failure |

Unknown errors count as "anything else": a wrong guess costs extra retries, not a
healthy event.

To resend an event that was set aside, after fixing the cause:

```sql
UPDATE outbox SET dead_at = NULL, failures = 0 WHERE event_id = '...';
```

**Publishers.** `PUBLISHER` selects `log` (default), `file` or `kafka`. Kafka
events go to one topic, keyed by event id, and count as sent once all in-sync
replicas have them. Kafka's own timeouts must end before the relay's 5 s timeout,
so the relay sees the real error; this is checked at boot.

**Limits.**
- The relay sends at most 200 events per second with default settings. Above
  that, events queue in the outbox and go out late.
- After a crash, events already claimed wait up to 30 s for their lease to end.
  After a long outage, an event may wait up to 5 min for its next try.
- A publish that never returns keeps its thread. If all 4 threads are stuck,
  nothing is sent until a restart. The Kafka publisher avoids this with its own
  timeouts.
- Events can arrive out of order.
- An event that is set aside only logs a warning.

## Holds

A hold reserves money by raising the wallet's held amount. It writes no ledger
row, because no money has moved. Only committing the hold moves money and writes
one.

Commit, rollback and expiry all use one compare-and-set on the hold status, so
only one can win.

Every second, a sweeper looks for overdue holds, using the database clock, and works
until none is left:

- Each transaction expires up to 100 holds. It locks their wallets in the same order as
  transfers, so the two do not deadlock.
- It releases money only for the holds it expired itself, not for one that a rollback
  settled first.
- After each transaction the sweeper rests three times as long as the transaction took,
  so transfers get their turn on busy wallets.

After an outage, 10,000 overdue holds clear in a median of 34 s with 1000 wallets and
40 s with 20 ([benchmark](benchmark-report.md#hold-expiry-after-an-outage)). Until then
their money stays reserved, but they can no longer be committed.

**Limits.**
- The sweeper waits at most 2 s for a locked wallet, then tries the same holds again on
  the next run. While that wallet stays locked, the holds after it wait too.
- Every expired hold writes an event, and the sweeper can write them faster than the relay
  sends them. After a large backlog, other events go out late.

## Fault injection

Used only by the tests, through environment variables:

- `CHAOS_HALT_AT` kills the process at a chosen point: after commit, or after
  publishing and before marking the event as sent.
- `PUBLISHER_FAULT` makes the publisher hang, fail a few times, or reject one
  event every time.

## Code structure

- **Workflow:** one business operation in one transaction. It locks wallets,
  validates, writes the movement, then writes the outbox event.
- **Task:** one small step used by workflows, testable on its own.
- **Packages** follow features (`wallet/`, `ledger/`, `outbox/`), with shared code
  in `common/`.

## Out of scope

Auth, frontend, multi-currency, fraud/risk, migration tooling,
metrics/tracing, rate limiting, pagination, multi-instance setups, idempotency
key cleanup, exactly-once delivery, partial hold captures, fees.
