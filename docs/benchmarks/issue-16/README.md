# Benchmark runs for the move to Spring Boot (#16)

Runs come from `tools/bench-compare.sh`. It alternates two jars in one session, so
only the ratio between them means something.

- `raw/`: 1.0.0 against commit `2279d15` (still Vert.x, without Mutiny). The load
  driver could use HTTP/2 here.
- 2.0.0 against 1.0.0: not run yet. 2.0.0 speaks only HTTP/1.1, so from now on the
  load driver uses HTTP/1.1 for both jars.

**Do not compare the 2.0.0 runs with earlier numbers**, in `raw/` or in the
[benchmark report](../../benchmark-report.md): the protocol is different.
