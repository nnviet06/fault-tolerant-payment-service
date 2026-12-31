"""Summarizes the runs of bench-holds.sh and checks them against the limits set before measuring.

  python tools/bench-holds-summary.py <raw-dir>

Limits: no hold settled twice; median time to clear at most 150 s and median backlog/none
throughput at least 0.90, at every wallet count. The old version has no limit.
Exit code: 0 = within the limits, 1 = a limit is hit, 2 = no result (missing or failed runs).
"""
import re
import statistics
import sys
from pathlib import Path

MIN_RATIO = 0.90
MAX_CLEAR_SEC = 150
CLEAR_WALLETS = (20, 1000, 10000)
OLD_WALLETS = (20, 1000)
LOAD_WALLETS = (20, 1000)
ROUNDS = {"race": 5, "clear": 5, "clear-old": 3, "none": 5, "backlog": 5}
HOLDS = {"race": 2000, "clear": 10000, "clear-old": 10000, "none": 300000, "backlog": 300000}
MIN_MEASURE_SEC = 60
MIN_WARMUP_SEC = 10
FIELDS = {
    "warmup": r"warmupSec=(\d+)",
    "tps": r"^clients=.* tps=([\d.]+)",
    "failed": r"^clients=.* non201=(\d+)",
    "measure": r"measureSec=(\d+)",
    "holds": r"^config: .*holds=(\d+)",
    "clear": r"^CLEARED .*seconds=([\d.]+)",
    "tx": r"^TRANSACTIONS count=(\d+)",
    "wallets": r"^TRANSACTIONS .*meanWallets=([\d.]+)",
    "median_ms": r"^TRANSACTIONS .*medianGapMs=([\d.]+)",
    "max_ms": r"^TRANSACTIONS .*maxGapMs=([\d.]+)",
    "twice": r"^SETTLED TWICE (\d+)",
    "sweeper": r"^RACE .*sweeperWon=(\d+)",
    "client": r"^RACE .*clientWon=(\d+)",
    "conflicts": r"^RACE .*conflictsSweeperWon=(\d+)",
    "taken": r"^RACE .*conflictsClientWon=(\d+)",
    "given_up": r"^SWEEPS GIVEN UP (\d+)",
}


NEEDED = {
    "race": ("sweeper", "client", "conflicts", "taken"),
    "clear": ("clear", "tx", "wallets", "median_ms", "max_ms"),
    "clear-old": ("clear", "tx", "wallets", "median_ms", "max_ms"),
    "none": ("tps", "failed", "measure"),
    "backlog": ("tps", "failed", "measure", "tx", "wallets", "median_ms", "max_ms"),
}


def read_runs(raw_dir, mode, wallets, problems, unread, jars):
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
        jar = re.search(r"^jar: (\S+)", text, re.M)
        jars["old" if mode == "clear-old" else "new"].add(jar.group(1) if jar else "unknown")
        config = f"mode={mode.removesuffix('-old')} holds={HOLDS[mode]} wallets={wallets} "
        if config not in text:
            problems.append(f"{path.name}: its config is not {config.strip()}")
        missing = [name for name in NEEDED[mode] + ("given_up",) if name not in run]
        if missing:
            problems.append(f"{path.name}: no value for {', '.join(missing)}")
        if run.get("holds") != HOLDS[mode]:
            problems.append(f"{path.name}: {run.get('holds', 0):.0f} holds, need {HOLDS[mode]}")
        if not re.search(r"^RUN OK", text, re.M):
            failed = re.findall(r"^CHECK FAILED +(.*)", text, re.M)
            problems.append(f"{path.name}: {'failed check: ' + '; '.join(failed) if failed else 'did not finish'}")
        elif mode in ("none", "backlog"):
            if run.get("failed", 0) > 0:
                problems.append(f"{path.name}: {run['failed']:.0f} requests failed")
            if not run.get("tps"):
                problems.append(f"{path.name}: no transfers")
            if run.get("measure", 0) < MIN_MEASURE_SEC or run.get("warmup", 0) < MIN_WARMUP_SEC:
                problems.append(f"{path.name}: warmup or window shorter than agreed")
        if not missing:
            runs[r] = run
        elif run.get("twice"):
            problems.append(f"{path.name}: A HOLD WAS SETTLED TWICE")
    return runs


def spread(values, digits):
    return (f"{statistics.median(values):.{digits}f} "
            f"({min(values):.{digits}f} to {max(values):.{digits}f})")


def print_transactions(run):
    return (f"{run['tx']:.0f} | {run['wallets']:.1f} | {run['median_ms']:.0f} "
            f"| {run['max_ms']:.0f} | {run['given_up']:.0f} |")


def main(raw_dir):
    problems, hits, checked = [], [], []
    jars = {"new": set(), "old": set()}
    unread = {path.name for path in Path(raw_dir).glob("*.txt")}

    def read(mode, wallets):
        runs = read_runs(raw_dir, mode, wallets, problems, unread, jars)
        checked.extend(runs.values())
        return runs

    print("Rollback against expiry\n\n| round | sweeper won | client won | conflicts, sweeper won "
          "| conflicts, client won |\n|---|---|---|---|---|")
    for r, run in read("race", 20).items():
        if "conflicts" in run:
            print(f"| {r} | {run['sweeper']:.0f} | {run['client']:.0f} | {run['conflicts']:.0f} "
                  f"| {run['taken']:.0f} |")

    # gaps run from one transaction's start to the next, so they include the sweeper's rest
    tx_header = ("transactions | wallets in each | median gap ms | longest gap ms "
                 "| sweeps given up |")
    for mode, title, counts in (("clear", "new version", CLEAR_WALLETS),
                                ("clear-old", "old version", OLD_WALLETS)):
        for wallets in counts:
            runs = {r: run for r, run in read(mode, wallets).items() if "clear" in run}
            print(f"\nTime to clear, {wallets} wallets, {title}\n\n| round | seconds | {tx_header}"
                  "\n|---|---|---|---|---|---|---|")
            for r, run in runs.items():
                print(f"| {r} | {run['clear']:.1f} | {print_transactions(run)}")
            if not runs:
                continue
            clears = [run["clear"] for run in runs.values()]
            print(f"\nmedian (range): {spread(clears, 1)} s, {len(clears)} rounds")
            if mode == "clear" and statistics.median(clears) > MAX_CLEAR_SEC:
                hits.append(f"{wallets} wallets: median time to clear is over {MAX_CLEAR_SEC} s")

    for wallets in LOAD_WALLETS:
        none, backlog = read("none", wallets), read("backlog", wallets)
        print(f"\nTransfers during expiry, {wallets} wallets\n\n| round | tps without backlog "
              f"| tps with | ratio | {tx_header}\n|---|---|---|---|---|---|---|---|---|")
        ratios = []
        for r, run in backlog.items():
            if "tx" in run and run.get("tps") and none.get(r, {}).get("tps"):
                ratios.append(run["tps"] / none[r]["tps"])
                print(f"| {r} | {none[r]['tps']:.1f} | {run['tps']:.1f} | {ratios[-1]:.3f} "
                      f"| {print_transactions(run)}")
        if ratios:
            print(f"\nmedian (range): ratio {spread(ratios, 3)}")
            if statistics.median(ratios) < MIN_RATIO:
                hits.append(f"{wallets} wallets: median ratio is below {MIN_RATIO:.2f}")

    twice = sum(run.get("twice", 0) for run in checked)
    if len(jars["new"]) != 1 or len(jars["old"]) != 1 or jars["new"] == jars["old"]:
        problems.append(f"jars are mixed up: new {sorted(jars['new'])}, old {sorted(jars['old'])}")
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
