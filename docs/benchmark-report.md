# Benchmark Report

Every throughput and timing number in this repo, with how it was measured.

## Setup

| | |
|---|---|
| Machine | One laptop: Intel i7-11800H (8 cores), 7.7 GB RAM, Windows 10 |
| Topology | Service, Postgres 17 and Redis 7 on the same machine (Docker Compose) |
| Load | 32 clients sending transfers between random wallets |
| Runs | 5 runs per test, 10 s warm-up + 60 s measured, old and new versions alternating in the same session |

Results are reported as median and min–max range. Runs vary by 20–40% on
this laptop, mostly because of occasional slow disk syncs, so a single run
says little. Raw output for every run is in `docs/benchmarks/issue-N/raw/`;
`python tools/bench-issue2-summary.py <raw dir>` rebuilds each table.

## Baseline (07/2026)

First measurements of the initial build. The throughput numbers are single
runs, so they are rough.

| What | Result |
|---|---|
| Torture scenarios | 9/9 pass |
| 100 concurrent withdrawals, funds for 10 | 10 succeed, 90 refused, final balance 0 |
| Pending event after a crash, measured from restart | published in ~30 ms median (1–53 ms), 20 restarts |
| Committed transfers, 20 wallets | 214–235 tps across 16, 32 and 64 clients |

The event timing mostly reflects when the relay's first 250 ms poll lands,
not processing speed. Throughput was capped by a global ledger lock (Phase D).

## Phase D — Where is the throughput ceiling? (#2)

**Problem.** Transfers stopped at about 250 per second.

**Method.** Each step of a transfer was timed. Raw data:
`docs/benchmarks/issue-2/raw/`.

| Test | Transfers/sec, median (range) |
|---|---|
| Baseline | 268 (263–320) |
| Disk sync at commit turned off | 499 (492–509) |
| Ledger lock removed (test branch, not merged) | 1205 (1145–1265) |
| Database alone, no service | ~3990 (3575–4162) |

**Findings.**
- The global ledger lock was the limit. It stayed held while each commit
  waited for the disk, so commits ran one at a time.
- The disk was not the limit: without the lock it handled ~4000 commits/sec.
- Occasional slow disk syncs (~25 ms instead of ~2 ms) stalled everything and
  caused most of the run-to-run spread; with disk sync off the spread fell to 4%.
- 1205 is a ceiling, not a forecast: that test dropped the hash chain entirely.

**Limits.** One laptop. The step timers cost ~6%, within noise.

## Phase E — Per-wallet hash chains (#4)

**Problem.** Measure what per-wallet hash chains gain over the global lock.

**Method.** As above. Raw data: `docs/benchmarks/issue-4/raw/`.

| Wallets | Before, tps | After, tps | Median gain |
|---|---|---|---|
| 1000 | 232 (200–322) | 939 (872–978) | 4.1× |
| 20 | 228 (212–251) | 379 (343–436) | 1.7× |

**Findings.**
- With many wallets, transfers on different wallets now commit in parallel.
- With few wallets the gain is smaller: transfers that share a wallet still
  wait for each other.
- The new limit is the pool of 16 database connections and the number of
  calls each transfer makes while holding one.
- The slowest commits got slower; the cause was not measured.

## Phase F — Fewer database calls per transfer (#11)

**The pre-set criterion was not met at 1000 wallets:** medians rose 25%, but
the before and after ranges overlap because round 2 slowed both versions.
Paired by round, the new version was faster in 10 of 10 pairs. The change was
kept on that basis. Future issues set a paired criterion before running.

**Problem.** After Phase E, each transfer held a connection across 12
database calls. #11 cut that to 9: the chain head is read together with the
wallet lock, and each wallet's balance and chain head change in one update.

**Method.** As above; before = `c63cc5a`, after = `4e982af`. Criterion set
before running: median gain of at least 10% and no overlap between the before
and after ranges, at 1000 wallets. Raw data: `docs/benchmarks/issue-11/raw/`.

| Wallets | Before, tps | After, tps | Median gain | Rounds won by after |
|---|---|---|---|---|
| 1000 | 890 (759–962) | 1112 (815–1284) | +25% | 5 of 5 |
| 20 | 386 (368–470) | 611 (497–626) | +58% | 5 of 5 |

**Findings.**
- With 20 wallets the gain is larger: transfers hold a busy wallet's lock for
  less time, so the queue behind it shrinks.
- The cause is only partly explained. At 1000 wallets each transaction stayed
  open ~3.6 ms less (17.3 → 13.7 ms). The timed steps account for ~1.4 ms of
  that, most of it the removed chain-head read. The rest falls outside the
  timed steps and was not measured.

**Limits.** One laptop; ranges are wide (21–42% of the median).
