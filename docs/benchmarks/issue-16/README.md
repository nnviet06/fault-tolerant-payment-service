# Benchmark runs for the move to Spring Boot (#16)

Runs come from `tools/bench-compare.sh`. It alternates two jars in one session, so
only the ratio between them means something.

- `raw/`: 1.0.0 against commit `2279d15` (still Vert.x, without Mutiny). The load
  driver could use HTTP/2 here.
- `raw-2.0.0/`: 1.0.0 against commit `ad1e323` (Spring Boot). 2.0.0 speaks only
  HTTP/1.1, so the load driver used HTTP/1.1 for both jars.

Median new/old over 5 rounds, with the lowest and highest round:

| Runs | 20 wallets | 1000 wallets |
|---|---|---|
| `raw/` | 1.08 (0.99 to 1.16) | 0.98 (0.94 to 1.03) |
| `raw-2.0.0/` | 1.02 (0.91 to 1.09) | 1.00 (0.93 to 1.01) |

Both pass the limit set before running: a median of at least 0.90. The same jar varied
by up to 14% between rounds of `raw-2.0.0/`, so this shows no slowdown, not a speedup.

**Do not compare the 2.0.0 runs with earlier numbers**, in `raw/` or in the
[benchmark report](../../benchmark-report.md): the protocol is different.
