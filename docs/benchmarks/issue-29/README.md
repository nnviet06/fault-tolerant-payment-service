# Clearing overdue holds in batches (#29)

Runs come from `tools/bench-holds.sh`. 10,000 holds pass their expiry while the sweeper
is off. The service then restarts with default settings while 32 clients send transfers
between the wallets that own the holds.

| Name in the raw files | Version |
|---|---|
| `9b04469-rest3` | Commit `ceb4493`. The jar was built just before that commit, from the same source |
| `bb50382` | The version before #29, same service code as `v2.0.0` |

Both ran in the same session, in turns. The old version ran 3 rounds, the new one 5, so
the old medians are less certain. The old version was not measured with 10,000 wallets.

Median, with the lowest and highest round:

| | 20 wallets | 1000 wallets | 10,000 wallets | Limit set before running |
|---|---|---|---|---|
| Seconds to clear, old | 378 (367 to 388) | 247 (246 to 252) | not measured | |
| Seconds to clear, new | **40** (33 to 45) | **34** (34 to 39) | **61** (60 to 70) | at most 150 |
| Throughput with / without backlog, new | 0.95 (0.94 to 1.04) | 0.98 (0.95 to 1.05) | not measured | at least 0.90 |
| Holds settled twice | 0 | 0 | 0 | 0 |

All limits are met. With the backlog, transfers were slower in 4 of 5 rounds at both
wallet counts: by about 5% in the median round at 20 wallets and 2% at 1000.

## What the throughput runs do not show

These runs use 300,000 overdue holds, so that some are left for the whole 60 s. The
sweeper works differently there than when it clears 10,000:

| | 20 wallets | 1000 wallets |
|---|---|---|
| Holds expired per second, throughput runs | 188 | 168 |
| Holds expired per second, clearing 10,000 | 251 | 295 |
| Wallets locked per transaction, throughput runs | 1 | 1 |
| Wallets locked per transaction, clearing 10,000 | 1 | 10 |

So the 5% and 2% are not measurements of the slowdown while 10,000 holds clear.

## Reading the raw files

- `medianGapMs` and `maxGapMs` are the time from the start of one transaction to the start
  of the next. They include the sweeper's rest, so they are not how long wallets stay locked.
- The longest gaps, up to 7 s, fit the slow disk writes of this laptop: in a separate check
  without the service, plain database commits also slowed down for about 10 s at a time.
  The reason for the slow writes is not known.

## Rollback against expiry

A separate test without transfers: 2,000 overdue holds, two per transaction (not the
default), while one client rolls back the holds the sweeper is about to expire. Each run
needs at least 100 conflicts.

| Round | Sweeper won | Client won | Conflicts, sweeper won | Conflicts, client won |
|---|---|---|---|---|
| 1 | 482 | 1518 | 36 | 186 |
| 2 | 467 | 1533 | 26 | 216 |
| 3 | 492 | 1508 | 39 | 198 |
| 4 | 482 | 1518 | 25 | 203 |
| 5 | 487 | 1513 | 23 | 204 |

Conflicts are not counted as in #8, so the two cannot be compared. #8 counted only
conflicts the sweeper won. Here a conflict the client won counts too: the sweeper had
picked the hold, but the rollback settled it first.

In every run, each settled hold has exactly one event, held money matches the active
holds, balances match the ledger, and there was no deadlock.

## One interruption

At 18:58 the terminal tool running the script stopped it because the laptop was low on
memory. 25 of the 46 runs were done and were kept. The run that was cut off had no result
yet: its file is in `raw/failed/`, and it was run again. The other 20 followed in the
planned order. No finished run was repeated.
