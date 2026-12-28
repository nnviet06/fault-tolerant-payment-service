"""Summarizes the runs of bench-holds.sh and checks them against the limits set before measuring.

  python tools/bench-holds-summary.py <raw-dir>

Limits: no hold settled twice; median backlog/none throughput at least 0.90 and median time to
clear at most 150 s, at every wallet count. The fast runs have no limit.
Exit code: 0 = within the limits, 1 = a limit is hit, 2 = no result (missing or failed runs).
"""
import re
import statistics
import sys
from pathlib import Path

MIN_RATIO = 0.90
MAX_CLEAR_SEC = 150
WALLETS = (20, 1000)
HOLDS = {"none": 10000, "backlog": 10000, "fast": 10000, "race": 2000}
ROUNDS = {"none": 5, "backlog": 5, "fast": 3, "race": 5}
MIN_MEASURE_SEC = 60
FIELDS = {
    "tps": r"^clients=.* tps=([\d.]+)",
    "failed": r"^clients=.* non201=(\d+)",
    "measure": r"measureSec=(\d+)",
    "holds": r"^config: .*holds=(\d+)",
    "clear": r"^CLEARED .*seconds=([\d.]+)",
    "sweep_ms": r"^SWEEPS .*medianMs=(\d+)",
    "over1s": r"^SWEEPS .*over1s=(\d+)",
    "sweeps": r"^SWEEPS count=(\d+)",
    "skipped": r"^SWEEPS .*skippedTicks=(-?\d+)",
    "speed": r"^SPEED holdsPerSecond=([\d.]+)",
    "twice": r"^SETTLED TWICE (\d+)",
    "sweeper": r"^RACE .*sweeperWon=(\d+)",
    "client": r"^RACE .*clientWon=(\d+)",
    "conflicts": r"^RACE .*conflicts=(\d+)",
}


def read_runs(raw_dir, mode, wallets, problems, unread):
    """Runs of one mode by round; every missing or failed run goes to problems."""
    runs = {}
    for r in range(1, ROUNDS[mode] + 1):
        path = Path(raw_dir) / f"{mode}-{wallets}w-r{r}.txt"
        if not path.exists():
            problems.append(f"{path.name}: missing")
            continue
        unread.discard(path.name)
        text = path.read_text(encoding="utf-8", errors="replace")
        found = {name: re.search(pattern, text, re.M) for name, pattern in FIELDS.items()}
        run = {name: float(match.group(1)) for name, match in found.items() if match}
        if "twice" not in run:
            problems.append(f"{path.name}: double settles not checked")
        # fast may need more holds to last through the window, the others may not differ
        holds = run.get("holds", 0)
        if holds < HOLDS[mode] or (mode != "fast" and holds != HOLDS[mode]):
            problems.append(f"{path.name}: {holds:.0f} holds, need {HOLDS[mode]}")
        if not re.search(r"^RUN OK", text, re.M):
            failed = re.findall(r"^CHECK FAILED +(.*)", text, re.M)
            problems.append(f"{path.name}: {'; '.join(failed) or 'did not finish'}")
        elif run.get("failed", 0) > 0:
            problems.append(f"{path.name}: {run['failed']:.0f} requests failed")
        elif mode != "race" and run["measure"] < MIN_MEASURE_SEC:
            problems.append(f"{path.name}: measured for less than {MIN_MEASURE_SEC} s")
        runs[r] = run
    return runs


def spread(values, digits):
    return (f"{statistics.median(values):.{digits}f} "
            f"({min(values):.{digits}f} to {max(values):.{digits}f})")


def main(raw_dir):
    problems, hits, twice = [], [], 0
    unread = {path.name for path in Path(raw_dir).glob("*.txt")}

    print("Rollback against expiry\n\n| round | sweeper won | client won | conflicts |\n|---|---|---|---|")
    for r, run in read_runs(raw_dir, "race", 20, problems, unread).items():
        twice += run.get("twice", 0)
        if "conflicts" in run:
            print(f"| {r} | {run['sweeper']:.0f} | {run['client']:.0f} | {run['conflicts']:.0f} |")

    for wallets in WALLETS:
        none, backlog, fast = (read_runs(raw_dir, mode, wallets, problems, unread)
                               for mode in ("none", "backlog", "fast"))
        twice += sum(run.get("twice", 0) for runs in (none, backlog, fast) for run in runs.values())
        for title, runs in (("100 holds per sweep", backlog), ("1000 holds per sweep", fast)):
            print(f"\n{wallets} wallets, {title}\n\n| round | tps without backlog | tps with | ratio "
                  "| seconds to clear | holds/s | median sweep ms | sweeps over 1 s | skipped ticks |"
                  "\n|---|---|---|---|---|---|---|---|---|")
            done = {r: run for r, run in runs.items()
                    if "clear" in run and none.get(r, {}).get("tps")}
            for r, run in done.items():
                run["ratio"] = run["tps"] / none[r]["tps"]
                print(f"| {r} | {none[r]['tps']:.1f} | {run['tps']:.1f} | {run['ratio']:.3f} "
                      f"| {run['clear']:.1f} | {run['speed']:.1f} | {run['sweep_ms']:.0f} "
                      f"| {run['over1s']:.0f}/{run['sweeps']:.0f} | {run['skipped']:.0f} |")
            if not done:
                continue
            ratios = [run["ratio"] for run in done.values()]
            clears = [run["clear"] for run in done.values()]
            print(f"\nmedian (range): ratio {spread(ratios, 3)}, seconds to clear {spread(clears, 1)}, "
                  f"holds/s {spread([run['speed'] for run in done.values()], 1)}")
            if runs is backlog:
                if statistics.median(ratios) < MIN_RATIO:
                    hits.append(f"{wallets} wallets: median ratio is below {MIN_RATIO:.2f}")
                if statistics.median(clears) > MAX_CLEAR_SEC:
                    hits.append(f"{wallets} wallets: median time to clear is over {MAX_CLEAR_SEC} s")

    problems += [f"{name}: not part of the agreed runs" for name in sorted(unread)]
    print(f"\nholds settled twice, all checked runs: {twice:.0f}\n")
    if twice:
        # certain even if other runs are missing
        print("LIMIT HIT: a hold was settled twice")
    if problems:
        print("NO RESULT:\n" + "\n".join(f"- {p}" for p in problems))
        return 1 if twice else 2
    if hits:
        print("LIMIT HIT:\n" + "\n".join(f"- {h}" for h in hits))
    elif not twice:
        print("WITHIN THE LIMITS")
    return 1 if hits or twice else 0


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit(__doc__)
    sys.exit(main(sys.argv[1]))
