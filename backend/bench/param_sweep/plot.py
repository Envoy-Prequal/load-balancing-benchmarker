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

# --- overnight scout->fill sweep: prequal (no metrics) vs peak_ewma, 3 het x 2 chaos ---
# These carry per-test harnessRef (het is selected via the harness branch) and grid=None
# (the controller picks rps adaptively, so the axis is derived from the matched runs).
NIGHT_SERIES = ["peak_ewma", PREQUAL_NO_METRICS]
HET_HARNESS = {"h1": "origin/exp/het-1p5-2", "h2": "origin/exp/het-2-4", "h3": "origin/exp/het-3-9"}
HET_TITLE = {"h1": "1:1.5:2", "h2": "1:2:4", "h3": "1:3:9"}
CHAOS_DEF = {"antag": (1, None, "antagonist seed=1"), "pod": (None, 7, "pod-chaos seed=7")}
NIGHT_TESTS = [
    {"name": f"night_{het}_{ch}", "submitted_by": f"night0622-{het}-{ch}",
     "grid": None, "series": NIGHT_SERIES, "harness": HET_HARNESS[het],
     "antagonist": a, "pod_chaos": p, "title": f"het {HET_TITLE[het]} — {t}"}
    for het in HET_HARNESS for ch, (a, p, t) in CHAOS_DEF.items()
]

# --- job-length sweep: longer jobs => staler peak_ewma EWMA => wider prequal edge ---
# Same light het (1:1.5:2) + same commit; variants differ only in work magnitude (xN),
# selected via harnessRef. Tests the feedback-freshness hypothesis under the CPU antagonist.
JOBLEN_VARIANTS = {
    "job1x": "origin/exp/het-1p5-2",
    "job10x": "origin/exp/het-1p5-2-job10x",
    "job100x": "origin/exp/het-1p5-2-job100x",
}
JOBLEN_MULT = {"job1x": 1, "job10x": 10, "job100x": 100}
# x1 reuses the night anchor; x10/x100 are RE-GRIDDED for ~70% backend CPU. The original
# 1/N-extrapolated grids ran the pods idle (x100 17-25%, x10 35-47% CPU) -> the antagonist
# created no contention, peak_ewma never went stale, no signal (x100 gap was even negative
# noise). The hash multiplier's CPU cost is sublinear, so loaded grids sit far above the
# 1/N knees. New loaded sweep tag: joblen0623hi. (Idle joblen0623/r5 runs left unplotted.)
JOBLEN_TAG = {"job1x": "night0622-h1-antag",
              "job10x": "joblen0623hi-job10x-antag",
              "job100x": "joblen0623hi-job100x-antag"}
JOBLEN_TESTS = [
    {"name": f"joblen_{v}", "submitted_by": JOBLEN_TAG[v], "grid": None,
     "series": NIGHT_SERIES, "harness": JOBLEN_VARIANTS[v], "antagonist": 1,
     "pod_chaos": None, "title": f"job x{JOBLEN_MULT[v]} — antagonist seed=1"}
    for v in JOBLEN_VARIANTS
]

TESTS = [
    {"name": "test_baseline", "submitted_by": "claude-sweep-hi2", "harness": HARNESS_REF,
     "grid": [2700, 3300, 3900, 4000, 4100, 4200, 4300], "series": SERIES,
     "antagonist": None, "pod_chaos": None, "title": "no chaos"},
    {"name": "test_antagonist_seed1", "submitted_by": "claude-sweep-antag300", "harness": HARNESS_REF,
     "grid": [3900, 4000, 4100, 4200], "series": CHAOS_SERIES,
     "antagonist": 1, "pod_chaos": None, "title": "antagonist seed=1 (300s)"},
    {"name": "test_podchaos_seed7", "submitted_by": "claude-sweep-pod7", "harness": HARNESS_REF,
     "grid": [3800, 3900, 4000, 4100, 4200, 4300], "series": CHAOS_SERIES,
     "antagonist": None, "pod_chaos": 7, "title": "pod-chaos seed=7"},
] + NIGHT_TESTS + JOBLEN_TESTS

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
    if harness_of(run) != test.get("harness", HARNESS_REF):
        return False
    p = run.get("params") or {}
    if p.get("antagonistSeed") != test["antagonist"]:
        return False
    if p.get("podChaosSeed") != test["pod_chaos"]:
        return False
    return True


def collect(runs, test):
    """(series, rps) -> {metric: [values]}, plus achieved rps, for one test."""
    grid = set(test["grid"]) if test.get("grid") else None  # None => accept all rps (adaptive)
    grouped = defaultdict(lambda: defaultdict(list))
    for r in runs:
        if not matches_test(r, test):
            continue
        label = series_label(r)
        if label is None or (grid is not None and r.get("rps") not in grid):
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

    # adaptive tests carry no fixed grid; derive the rps axis from the matched runs
    grid = test.get("grid") or sorted({rps for (_, rps) in grouped})
    if not grid:
        print("  no matched runs; skipping figures")
        return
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

    for metric, ylabel in [("errPct", "error rate (%)"), ("cpu", "backend CPU (% of alloc)")]:
        fig, ax = plt.subplots(figsize=(7, 4.5))
        for label in plot_series:
            xs, ys = series(label, metric)
            if xs:
                ax.plot(xs, ys, marker="o", label=label)
        ax.set_xlabel("offered rps")
        ax.set_ylabel(ylabel)
        ax.set_title(f"rps vs {ylabel}{suffix}")
        if metric == "errPct":
            ax.set_xscale("log")
            ax.set_yscale("log")
        ax.set_xticks(grid)
        ax.xaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda x, _: str(int(x))))
        ax.grid(True, alpha=0.3)
        ax.legend()
        fig.savefig(out / f"rps_vs_{metric}.png", bbox_inches="tight")
        plt.close(fig)
    print("  wrote rps_vs_errPct.png, rps_vs_cpu.png")

    # combined latency: 2x2 subplots for p50/p95/p99/p999
    LAT_METRICS = [("p50", "p50 (ms)"), ("p95", "p95 (ms)"), ("p99", "p99 (ms)"), ("p999", "p99.9 (ms)")]
    fig, axes = plt.subplots(2, 2, figsize=(12, 8))
    for ax, (metric, ylabel) in zip(axes.flat, LAT_METRICS):
        for label in plot_series:
            xs, ys = series(label, metric)
            if xs:
                ax.plot(xs, ys, marker="o", label=label)
        ax.set_xlabel("offered rps")
        ax.set_ylabel(ylabel)
        ax.set_title(ylabel)
        ax.set_xscale("log")
        ax.set_yscale("log")
        ax.set_xticks(grid)
        ax.xaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda x, _: str(int(x))))
        ax.grid(True, alpha=0.3)
        ax.legend(fontsize=7)
    fig.suptitle(f"latency percentiles{suffix}")
    fig.tight_layout()
    fig.savefig(out / "rps_vs_latency.png", bbox_inches="tight")
    plt.close(fig)
    print("  wrote rps_vs_latency.png")

    # bonus: offered vs achieved rps
    fig, ax = plt.subplots(figsize=(7, 4.5))
    for label in plot_series:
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


def joblen_summary(runs, base):
    """The headline figure: peak_ewma-minus-prequal gap (errPct + p99) vs job length.

    For each xN variant, averages the gap across its sub-knee rps points (all held at
    comparable utilization fractions). Hypothesis: gap grows with N as peak_ewma's EWMA
    goes staler while prequal's probe stays fresh.
    """
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
        import matplotlib.ticker
    except ImportError:
        return

    def gap(pq, pe, metric):
        a, b = mean(pq.get(metric, [])), mean(pe.get(metric, []))
        return None if a is None or b is None else b - a

    # x1 reuses the full night sweep (up to saturation); cap each variant at its loaded
    # ceiling so the gap is averaged over comparable (~55-90% CPU, unsaturated) load.
    # x10/x100 caps follow the re-gridded joblen0623hi grids ([600,900,1200],[120,180,240]).
    subknee_max = {"job1x": 4600, "job10x": 1200, "job100x": 240}
    mults, err_gap, p99_gap = [], [], []
    for v in JOBLEN_VARIANTS:                       # ordered x1, x10, x100
        test = next(t for t in JOBLEN_TESTS if t["name"] == f"joblen_{v}")
        grouped = collect(runs, test)
        e_diffs, p_diffs = [], []
        rpss = sorted({rps for (_, rps) in grouped if rps <= subknee_max.get(v, 1e12)})
        for rps in rpss:
            pq = grouped.get((PREQUAL_NO_METRICS, rps))
            pe = grouped.get(("peak_ewma", rps))
            if not pq or not pe:
                continue
            ge, gp = gap(pq, pe, "errPct"), gap(pq, pe, "p99")
            if ge is not None:
                e_diffs.append(ge)
            if gp is not None:
                p_diffs.append(gp)
        if not e_diffs and not p_diffs:
            continue
        mults.append(JOBLEN_MULT[v])
        err_gap.append(mean(e_diffs))
        p99_gap.append(mean(p_diffs))

    if not mults:
        print("joblen_summary: no matched runs yet; skipping")
        return
    out = base / "joblen_summary"
    out.mkdir(parents=True, exist_ok=True)
    fig, (a1, a2) = plt.subplots(1, 2, figsize=(11, 4.5))
    a1.plot(mults, err_gap, marker="o", color="crimson")
    a1.axhline(0, color="k", lw=0.8, alpha=0.5)
    a1.set_xscale("log"); a1.set_xticks(mults)
    a1.get_xaxis().set_major_formatter(matplotlib.ticker.FuncFormatter(lambda x, _: f"x{int(x)}"))
    a1.set_xlabel("job-length multiplier"); a1.set_ylabel("peak_ewma − prequal  errPct (pp)")
    a1.set_title("error-rate gap vs job length"); a1.grid(True, alpha=0.3)
    a2.plot(mults, p99_gap, marker="o", color="navy")
    a2.axhline(0, color="k", lw=0.8, alpha=0.5)
    a2.set_xscale("log"); a2.set_xticks(mults)
    a2.get_xaxis().set_major_formatter(matplotlib.ticker.FuncFormatter(lambda x, _: f"x{int(x)}"))
    a2.set_xlabel("job-length multiplier"); a2.set_ylabel("peak_ewma − prequal  p99 (ms)")
    a2.set_title("p99 gap vs job length"); a2.grid(True, alpha=0.3)
    fig.suptitle("prequal edge over peak_ewma vs job length (antagonist, het 1:1.5:2)")
    fig.tight_layout()
    fig.savefig(out / "gap_vs_joblength.png", bbox_inches="tight")
    plt.close(fig)
    print(f"  wrote {out}/gap_vs_joblength.png  (mults {mults}, errgap {[round(x,2) for x in err_gap]})")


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
        total = len(test["series"]) * len(test["grid"]) if test.get("grid") else "?"
        print(f"{test['name']}: matched {nruns} runs across {ncells}/{total} cells")
        write_csv(grouped, out)
        make_figures(grouped, out, test)

    if not args.test:
        joblen_summary(runs, base)


if __name__ == "__main__":
    main()
