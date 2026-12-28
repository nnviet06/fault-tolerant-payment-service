# Hold sweeper with a backlog of overdue holds (#8)

Runs come from `tools/bench-holds.sh` on commit `bb50382` (Spring Boot, Java 21).
10,000 holds pass their expiry while the sweeper is off. The service then restarts
with default settings (up to 100 holds per sweep, one sweep a second at most) while
32 clients send transfers between the wallets that own the holds. The runs without a
backlog have the same 10,000 holds, not yet expired.

Median over 5 rounds, with the lowest and highest round:

| | 20 wallets | 1000 wallets | Limit set before running |
|---|---|---|---|
| Throughput with / without backlog | 0.95 (0.82 to 0.99) | 1.01 (0.97 to 1.16) | at least 0.90 |
| Seconds until no overdue hold is left | **381** (363 to 384) | **249** (240 to 257) | at most 150 |
| Holds settled twice | 0 | 0 | 0 |

- **The time limit is missed at both wallet counts**, in every round.
- **Transfers stay within the limit.** At 20 wallets all 5 rounds were slower with the
  backlog, by about 5% in the median round. At 1000 wallets the median shows no
  slowdown.

## Where the time goes

The sweeper settles holds one after another, each in its own transaction, so 10,000 holds
take 100 sweeps. All 500 sweeps of the 5 rounds:

| Seconds per sweep | 20 wallets | 1000 wallets |
|---|---|---|
| Median | 2.3 | 1.2 |
| Mean | 3.1 | 1.8 |
| Slowest 5% took at least | 11.5 | 5.8 |
| Longest | 22.2 | 10.6 |

- **The median hides the slow sweeps.** At 20 wallets, 51 of the 500 sweeps took over 5 s
  and used 35% of the sweeping time. They return roughly every 10 sweeps (every 15 at
  1000 wallets). The cause is not known yet.
- **The sweeper idles between sweeps.** A sweep that runs past one second misses the next
  ticks, so the sweeper waits for the following one. Per round that adds about 65 s at 20
  wallets and 73 s at 1000.

At 20 wallets this gives about 315 s of sweeping plus 65 s between sweeps, which
matches the 381 s above.

## 1000 holds per sweep

In 3 rounds with no limit set, clearing took 317 s (243 to 324) at 20 wallets and 168 s
(140 to 200) at 1000 wallets.

## Rollback against expiry

A separate test without transfers: 2,000 overdue holds, all in one sweep (not the
default), while one client rolls back the holds the sweeper is about to expire. A
conflict means the expiry began while the rollback of the same hold was running, and won.

| Round | Sweeper won | Client won | Conflicts |
|---|---|---|---|
| 1 | 1132 | 868 | 167 |
| 2 | 1145 | 855 | 171 |
| 3 | 1157 | 843 | 186 |
| 4 | 1215 | 785 | 219 |
| 5 | 1183 | 817 | 196 |

No hold was settled twice, every rollback answer matched the hold, and all commits on
overdue holds were refused. In every run of both tests, each settled hold has exactly one
event, held money matches the active holds, and balances match the ledger.
