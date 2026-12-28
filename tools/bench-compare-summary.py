"""Compares the runs of bench-compare.sh: new/old throughput per round, then the median ratio.

  python tools/bench-compare-summary.py <raw-dir> [rounds] [wallets...]    (default: 5 20 1000)

Passes if the median ratio is at least 0.90 at every wallet count.
Exit code: 0 = pass, 1 = below the limit, 2 = no result (missing, failed or too short runs).
"""
import re
import statistics
import sys
from pathlib import Path

MIN_RATIO = 0.90
MIN_ROUNDS = 5
MIN_MEASURE_SEC = 60


def read_run(path, problems):
    """Throughput of one run, or None; anything wrong with the run goes to problems."""
    if not path.exists():
        problems.append(f"{path.name}: missing")
        return None
    text = path.read_text(encoding="utf-8", errors="replace")
    result = re.search(r"^clients=\d+ window=[\d.]+s committed=\d+ tps=([\d.]+) non201=(\d+)",
                       text, re.M)
    if not result or float(result.group(1)) == 0:
        problems.append(f"{path.name}: no throughput")
        return None
    if int(result.group(2)) > 0:
        problems.append(f"{path.name}: {result.group(2)} requests failed")
    measured = re.search(r"measureSec=(\d+)", text)
    if not measured or int(measured.group(1)) < MIN_MEASURE_SEC:
        problems.append(f"{path.name}: measured for less than {MIN_MEASURE_SEC} s")
    return float(result.group(1))


def main(raw_dir, rounds=5, *wallet_counts):
    rounds, problems, medians = int(rounds), [], []
    if rounds < MIN_ROUNDS:
        problems.append(f"only {rounds} rounds, need {MIN_ROUNDS}")
    print("| wallets | round | old tps | new tps | new/old |\n|---|---|---|---|---|")
    for wallets in wallet_counts or ("20", "1000"):
        ratios = []
        for r in range(1, rounds + 1):
            old, new = (read_run(Path(raw_dir) / f"{side}-{wallets}w-r{r}.txt", problems)
                        for side in ("old", "new"))
            if old and new:
                ratios.append(new / old)
                print(f"| {wallets} | {r} | {old:.1f} | {new:.1f} | {new / old:.3f} |")
        if ratios:
            medians.append(statistics.median(ratios))
            print(f"| {wallets} | **median** | | | **{medians[-1]:.3f}** |")

    print()
    if problems:
        print("NO RESULT:\n" + "\n".join(f"- {p}" for p in problems))
        return 2
    passed = all(m >= MIN_RATIO for m in medians)
    print(f"{'PASS' if passed else 'BELOW THE LIMIT'}: median new/old must be >= {MIN_RATIO:.2f} "
          "at every wallet count")
    return 0 if passed else 1


if __name__ == "__main__":
    if len(sys.argv) < 2:
        sys.exit(__doc__)
    sys.exit(main(*sys.argv[1:]))
