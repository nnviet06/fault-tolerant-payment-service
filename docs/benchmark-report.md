# Benchmark Report

Every throughput and timing number in this repo, with how it was measured.

## Setup

| | |
|---|---|
| **Machine** | One laptop: Intel i7-11800H (8 cores), 7.7 GB RAM, Windows 10 |
| **Services** | The service, Postgres 17 and Redis 7 on that laptop (Docker Compose) |
| **Load** | 32 clients sending transfers between random wallets |
| **Runs** | 5 per test, each with 10 s warm-up and 60 s measured |

Results are the median, with the lowest and highest run in brackets. Runs often
vary by 20–40% on this laptop, and once by 53%, mostly because of occasional slow
disk writes, so a single run says little. When two versions are compared, their
runs alternate in the same session. Numbers from different sections come from
different commits and sessions, so compare them only within a table.

To run one benchmark and summarize the results (this empties Postgres and Redis):

```bash
docker compose up -d
mvn package -DskipTests
javac -d target/bench tools/LoadDriver.java
tools/bench-issue2.sh app my-run 32 1000 true yes    # 32 clients, 1000 wallets
python tools/bench-issue2-summary.py docs/benchmarks/issue-2/raw
```

## Baseline (07/2026)

First measurements of the initial version, at commit `2477d85`. Each throughput
number is a single run, so it is rough.

| What | Result |
|---|---|
| Torture scenarios | 9 of 9 pass |
| 100 withdrawals at once, with money for 10 | 10 succeed, 90 refused, final balance 0 |
| Time to send a pending event after a crash and restart | ~30 ms (1–53 ms), 20 restarts |
| Transfers, 20 wallets | 214–235 tps with 16, 32 and 64 clients |

The event time mostly shows when the relay's first 250 ms check happens. It
covers a crash before the relay claims the event. Since
[#9](https://github.com/nnviet06/fault-tolerant-payment-service/issues/9), an
event that was already claimed waits up to 30 s first.

## Throughput bottleneck analysis

**Question.** Why do transfers stop at about 250 tps?
([#2](https://github.com/nnviet06/fault-tolerant-payment-service/issues/2))

**Method.** Time each step of a transfer, then remove one suspect at a time. Raw
data: `docs/benchmarks/issue-2/raw/`.

| Test | Commit | Wallets | tps |
|---|---|---|---|
| Unchanged | `8aa6aa1` | 20 | 307 (255–317) |
| Unchanged | `d62f25e` | 1000 | 268 (263–320) |
| No waiting for the disk at commit | `8aa6aa1` | 20 | 499 (492–509) |
| No global ledger lock (experiment, not merged) | `9cf8c0e` | 1000 | 1205 (1145–1265) |
| Database alone, without the service (16 clients) | `d39679c` | – | 3986 (3575–4162) |

**Findings.**
- The global ledger lock was the bottleneck. Each transfer held it while waiting
  for the disk at commit, so commits ran one at a time.
- The disk was not the limit: the database alone reached ~4000 commits per second.
- 1205 tps is an upper bound, because that experiment also removed the hash chain.

## Per-wallet hash chains

**Change.** Replaced the global hash chain and its lock with one chain per wallet
([#4](https://github.com/nnviet06/fault-tolerant-payment-service/issues/4)).
Before: `d07ea2d`, after: `9046342`. Raw data: `docs/benchmarks/issue-4/raw/`.

| Wallets | Before, tps | After, tps | Median gain |
|---|---|---|---|
| 1000 | 232 (200–322) | 939 (872–978) | 4.1× |
| 20 | 228 (212–251) | 379 (343–436) | 1.7× |

**Findings.**
- With 1000 wallets, transfers on different wallets now commit in parallel.
- With 20 wallets the gain is smaller, because transfers that share a wallet still
  wait for each other.
- The next limit is the pool of 16 database connections, and how many calls each
  transfer makes while holding one.
- The slowest commits got slower. The cause was not measured.

## Fewer database calls per transfer

**Change.** Reduced database calls per transfer from 12 to 9 by reading the chain
head with the wallet lock and updating it together with the balance
([#11](https://github.com/nnviet06/fault-tolerant-payment-service/issues/11)).
Before: `c63cc5a`, after: `4e982af`. Raw data: `docs/benchmarks/issue-11/raw/`.

**The goal set before the test was not met.** It asked for a median gain of at
least 10% with 1000 wallets, and no overlap between the before and after ranges.
The median rose 25%, but the ranges overlap because one round was slow for both
versions. The change was kept because the new version was faster in all 10
before/after pairs.

| Wallets | Before, tps | After, tps | Median gain | Pairs won |
|---|---|---|---|---|
| 1000 | 890 (759–962) | 1112 (815–1284) | +25% | 5 of 5 |
| 20 | 386 (368–470) | 611 (497–626) | +58% | 5 of 5 |

**Findings.**
- With 20 wallets the gain is larger, because each transfer holds a busy wallet's
  lock for less time.
- With 1000 wallets the gain is only partly explained. Each transaction got ~3.6 ms
  shorter (17.3 → 13.7 ms), and the timed steps account for ~1.4 ms of that.

## Move to Spring Boot

**Question.** Does moving from Vert.x to Spring Boot slow transfers down?
([#16](https://github.com/nnviet06/fault-tolerant-payment-service/issues/16))
Before: `v1.0.0`, after: `ad1e323`, both on Java 17 and HTTP/1.1. Raw data:
`docs/benchmarks/issue-16/raw-2.0.0/`.

The goal set before the test was a median after/before ratio of at least 0.90. It was
met.

| Wallets | Before, tps | After, tps | After/before, 5 pairs |
|---|---|---|---|
| 1000 | 1391 (1327–1400) | 1390 (1238–1395) | 1.00 (0.93–1.01) |
| 20 | 701 (684–778) | 731 (707–753) | 1.02 (0.91–1.09) |

**Findings.**
- No slowdown was measured. It is not a speedup either: the same version varied by up
  to 14% between rounds.
- Earlier sections could use HTTP/2, so their numbers cannot be compared with these.

To compare two versions: `tools/bench-compare.sh <old.jar> <new.jar> <raw-dir>`.

## Hold expiry after an outage

**Question.** How long do 10,000 overdue holds take to clear after an outage, and do
transfers slow down meanwhile? [#8](https://github.com/nnviet06/fault-tolerant-payment-service/issues/8)
found that version 2.0.0 misses the 150 s goal; [#29](https://github.com/nnviet06/fault-tolerant-payment-service/issues/29)
changed the sweeper.

**Method.** Let 10,000 holds expire while the sweeper is off, then restart the service
with default settings while 32 clients send transfers. Before: `v2.0.0`, 3 runs. After:
`ceb4493`, 5 runs. Both on Java 21, in turns. Raw data and details:
[issue-29](benchmarks/issue-29/README.md).

**All goals were met.**

| | 1000 wallets | 20 wallets | 10,000 wallets | Goal set before the test |
|---|---|---|---|---|
| Time to clear, before | 247 s (246–252) | 378 s (367–388) | not measured | |
| Time to clear, after | 34 s (34–39) | 40 s (33–45) | 61 s (60–70) | at most 150 s |
| Transfer throughput, with/without backlog, after | 0.98 (0.95–1.05) | 0.95 (0.94–1.04) | not measured | at least 0.90 |
| Holds settled twice | 0 | 0 | 0 | 0 |

**Findings.**
- The old sweeper used one transaction per hold and stopped after 100 holds until the next
  tick. The new one expires up to 100 holds per transaction and goes on until none is left.
- With a backlog, transfers were slower in 4 of 5 rounds, by about 5% in the median round
  with 20 wallets and 2% with 1000.
- The throughput runs use 300,000 overdue holds, enough for the whole 60 s. The sweeper
  expires fewer holds per second there than when it clears 10,000, so these percentages
  are not the slowdown while 10,000 holds clear.
- In a separate test, a client rolled back holds while they were expiring. No hold was
  settled twice there either.

To run it again: `tools/bench-holds.sh <new.jar> <raw-dir> <old.jar>`.
