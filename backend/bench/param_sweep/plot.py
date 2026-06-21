#!/usr/bin/env python3
"""Graph the fixed-rps sweeps from the bench server's /results.json.

The server aggregates each run (mean across reps) into /results.json with
p50/p95/p99/p999, errPct, cpu, rps, plus the recorded antagonist/pod-chaos seeds.
This pulls those, splits them into independent TESTS (each its own submittedBy tag +
chaos config), and writes one figures subfolder per test, each with the 4 policy
lines (least_request, peak_ewma, prequal, prequal observability) per metric + a
tidy sweep.csv.

  python3 bench/plot.py                 # all tests -> bench/figures/<test>/
  python3 bench/plot.py --test test_podchaos_seed7   # one test only
"""

import argparse
import csv
import json
import statistics
import urllib.request
from collections import defaultdict
from pathlib import Path

SERVER = "http://100.92.3.67:30443"
HARNESS_REF = "origin/exp/no-per-rep-rescale"
# Baseline prequal is pinned to this commit; the main-branch prequal carries
# observability metrics. Both run as policy=prequal, split here by code sha.
PREQUAL_BASE_SHA = "32012a32"
# Two prequal builds: pinned baseline @32012a32 (no observability metrics) vs
# main (adds the metrics path). Counterintuitively the metrics build holds the
# knee better — see investigation. Chaos tests carry only the metrics build.
PREQUAL_NO_METRICS = "prequal (no metrics)"
PREQUAL_METRICS = "prequal (metrics)"
SERIES = ["least_request", "peak_ewma", PREQUAL_NO_METRICS, PREQUAL_METRICS]

# Each test is an independent sweep: its own submittedBy tag, rps grid, and chaos
# config (antagonist/pod-chaos seed, None = off). One figures subfolder per test.
# Chaos tests drop the obs-prequal line: its only value is overhead vs the
# baseline prequal, already captured in test_baseline (no chaos).
CHAOS_SERIES = ["least_request", "peak_ewma", PREQUAL_METRICS]
TESTS = [
    {"name": "test_baseline", "submitted_by": "claude-sweep-hi2",
     "grid": [2700, 3300, 3900, 4000, 4100, 4200, 4300], "series": SERIES,
     "antagonist": None, "pod_chaos": None, "title": "no chaos"},
    {"name": "test_antagonist_seed1", "submitted_by": "claude-sweep-antag300",
     "grid": [3900, 4000, 4100, 4200], "series": CHAOS_SERIES,
     "antagonist": 1, "pod_chaos": None, "title": "antagonist seed=1 (300s)"},
    {"name": "test_podchaos_seed7", "submitted_by": "claude-sweep-pod7",
     "grid": [3800, 3900, 4000, 4100, 4200, 4300], "series": CHAOS_SERIES,
     "antagonist": None, "pod_chaos": 7, "title": "pod-chaos seed=7"},
]

# metric key in results.json -> axis label
METRICS = [
    ("p50", "p50 latency (ms)"),
    ("p95", "p95 latency (ms)"),
    ("p99", "p99 latency (ms)"),
    ("p999", "p99.9 latency (ms)"),
    ("errPct", "error rate (%)"),
    ("cpu", "backend CPU (% of alloc)"),
]


def series_label(run):
    """Map a run to one of SERIES, or None to drop it."""
    pol = run.get("policy")
    if pol in ("least_request", "peak_ewma"):
        return pol
    if pol == "prequal":
        sha = run.get("sha") or ""
        return PREQUAL_NO_METRICS if sha.startswith(PREQUAL_BASE_SHA) else PREQUAL_METRICS
    return None


def fetch_runs():
    runs, off = [], 0
    while True:
        url = f"{SERVER}/results.json?limit=50&offset={off}"
        with urllib.request.urlopen(url, timeout=30) as resp:
            page = json.load(resp)
        batch = page.get("runs", [])
        runs += batch
        off += len(batch)
        if not batch or off >= page.get("total", 0):
            break
    return runs


def harness_of(run):
    return (run.get("params") or {}).get("harnessRef")


def matches_test(run, test):
    """True if run belongs to this test: tag + harness + chaos config all agree."""
    if run.get("submittedBy") != test["submitted_by"]:
        return False
    if harness_of(run) != HARNESS_REF:
        return False
    p = run.get("params") or {}
    if p.get("antagonistSeed") != test["antagonist"]:
        return False
    if p.get("podChaosSeed") != test["pod_chaos"]:
        return False
    return True


def collect(runs, test):
    """(series, rps) -> {metric: [values]}, plus achieved rps, for one test."""
    grid = set(test["grid"])
    grouped = defaultdict(lambda: defaultdict(list))
    for r in runs:
        if not matches_test(r, test):
            continue
        label = series_label(r)
        if label is None or r.get("rps") not in grid:
            continue
        key = (label, r["rps"])
        for m, _ in METRICS:
            if r.get(m) is not None:
                grouped[key][m].append(r[m])
        tot, reps = r.get("totalReq"), r.get("reps")
        dur = (r.get("params") or {}).get("duration")
        if tot and reps and dur:
            ach = tot / (reps * dur)
            grouped[key]["achieved"].append(ach)
            err_pct = r.get("errPct")
            if err_pct is not None:
                grouped[key]["errPct"].append(err_pct)
    return grouped


def mean(xs):
    return statistics.mean(xs) if xs else None


def _fmt(v):
    return "" if v is None else round(v, 3)


def write_csv(grouped, out):
    path = out / "sweep.csv"
    cols = ["series", "rps", "achieved_rps", "runs", *[m for m, _ in METRICS]]
    with path.open("w", newline="") as f:
        w = csv.writer(f)
        w.writerow(cols)
        for (label, rps) in sorted(grouped, key=lambda k: (k[0], k[1])):
            g = grouped[(label, rps)]
            n = max((len(g[m]) for m, _ in METRICS), default=0)
            w.writerow([label, rps, _fmt(mean(g.get("achieved", []))), n,
                        *[_fmt(mean(g.get(m, []))) for m, _ in METRICS]])
    print(f"  wrote {path}")


def make_figures(grouped, out, test):
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
        import matplotlib.ticker
    except ImportError:
        print("  matplotlib not installed; sweep.csv written, skipping figures")
        return

    grid = test["grid"]
    plot_series = test["series"]
    suffix = f" — {test['title']}"

    def series(label, metric):
        xs, ys = [], []
        for rps in grid:
            g = grouped.get((label, rps))
            if g and g.get(metric):
                xs.append(rps)
                ys.append(mean(g[metric]))
        return xs, ys

    for metric, ylabel in METRICS:
        fig, ax = plt.subplots(figsize=(7, 4.5))
        for label in plot_series:
            xs, ys = series(label, metric)
            if xs:
                ax.plot(xs, ys, marker="o", label=label)
        ax.set_xlabel("offered rps")
        ax.set_ylabel(ylabel)
        ax.set_title(f"rps vs {ylabel}{suffix}")
        if metric in ("p50", "p95", "p99", "p999", "errPct"):
            ax.set_xscale("log")
            ax.set_yscale("log")
        ax.set_xticks(grid)
        ax.xaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda x, _: str(int(x))))
        ax.grid(True, alpha=0.3)
        ax.legend()
        fig.savefig(out / f"rps_vs_{metric}.png", bbox_inches="tight")
        plt.close(fig)
    print(f"  wrote rps_vs_*.png ({len(METRICS)} metrics)")

    # bonus: offered vs achieved rps
    fig, ax = plt.subplots(figsize=(7, 4.5))
    for label in SERIES:
        xs, ys = series(label, "achieved")
        if xs:
            ax.plot(xs, ys, marker="o", label=label)
    lim = [min(grid), max(grid)]
    ax.plot(lim, lim, "k--", alpha=0.4, label="ideal")
    ax.set_xlabel("offered rps")
    ax.set_ylabel("achieved rps")
    ax.set_title(f"offered vs achieved rps{suffix}")
    ax.grid(True, alpha=0.3)
    ax.legend()
    fig.savefig(out / "offered_vs_achieved.png", bbox_inches="tight")
    plt.close(fig)
    print("  wrote offered_vs_achieved.png")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--test", help="only this test (default: all)")
    ap.add_argument("--out", default=str(Path(__file__).resolve().parent / "figures"))
    args = ap.parse_args()

    base = Path(args.out)
    runs = fetch_runs()
    tests = [t for t in TESTS if not args.test or t["name"] == args.test]
    for test in tests:
        out = base / test["name"]
        out.mkdir(parents=True, exist_ok=True)
        grouped = collect(runs, test)
        ncells = len(grouped)
        nruns = sum(len(v.get("p50", [])) for v in grouped.values())
        print(f"{test['name']}: matched {nruns} runs across {ncells}/"
              f"{len(test['series']) * len(test['grid'])} cells")
        write_csv(grouped, out)
        make_figures(grouped, out, test)


if __name__ == "__main__":
    main()
