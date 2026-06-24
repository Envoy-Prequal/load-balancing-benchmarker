#!/usr/bin/env python3
"""Adaptive scout->fill rps sweep: prequal vs peak_ewma x 3 het x 2 chaos.

Runs as an UNATTENDED client loop against the bench server (default localhost:30443,
so it can run on daisy under nohup). For each cell (algo, het, chaos) it:

  1. SCOUT  - submits a uniform 600-step rps grid (1 rep, 90s) and waits for results,
  2. detects the KNEE with tightened, two-point-confirmed triggers (no false trips),
     auto-extending the grid by +/-600 if the knee lands at an edge,
  3. FILL   - subdivides around the knee by halving (k+/-300, k+/-150) at 3 reps,
  4. waits for the fill to land, then moves to the next cell.

Heterogeneity is selected per request via harnessRef (which harness branch the server
overlays -> deploy/backend.yaml). The module code is pinned to one commit so only the
LB policy varies between the two algos. Graph the result with plot.py.

  python3 scout_fill.py --dry-run        # print the cell/grid plan, submit nothing
  python3 scout_fill.py --only h1-antag  # one cell-group only (het-chaos)
  nohup python3 scout_fill.py > sweep.log 2>&1 &   # the overnight run (on daisy)
"""

import argparse
import json
import statistics
import sys
import time
import urllib.request
from collections import defaultdict

SERVER = "http://localhost:30443"   # daisy is the bench-server node; --server to override
PROFILE = "realistic"
DURATION = 90
STEP = 600                          # base scout step; fill halves it (300, 150)
SCOUT_REPS = 1
FILL_REPS = 3
TAG_PREFIX = "night0622"

# Module commit under test (19b repo): the no-metrics prequal baseline. BOTH policies
# run at this commit so only `policy` differs between the two algo lines.
COMMIT_SHA = "32012a3239c5999e0cf10c301f524f4e58052e4b"
ALGOS = ["prequal", "peak_ewma"]

# het -> (harnessRef overlay, scout grid). Heavier het => lower knee => lower grid.
HETS = {
    "h1": ("origin/exp/het-1p5-2", [2200, 2800, 3400, 4000, 4600, 5200]),
    "h2": ("origin/exp/het-2-4",   [1600, 2200, 2800, 3400, 4000, 4600]),
    "h3": ("origin/exp/het-3-9",   [3400, 4000, 4600, 5200, 5800]),
}
# chaos -> seed kwargs merged into the request body.
CHAOS = {
    "antag": {"antagonistSeed": 1},
    "pod":   {"podChaosSeed": 7},
}

# knee triggers (tightened so a lone noisy sample can't trip)
LAT_MULT = 5.0      # p50 > 5x baseline ...
ERR_PCT = 2.0       # errPct > 2% ...
ACH_FRAC = 0.85     # achieved < 0.85 x offered
MAX_EXTEND = 2      # grid auto-extensions per direction

POLL_SECS = 30
BATCH_TIMEOUT = 2 * 3600   # give up waiting on a batch after 2h, proceed with what landed


# ----- server I/O -------------------------------------------------------------

def post(payload, server):
    req = urllib.request.Request(
        f"{server}/bench?async=1",
        data=json.dumps(payload).encode(),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=30) as resp:
        return resp.status, json.load(resp)


def fetch_runs(server):
    runs, off = [], 0
    while True:
        url = f"{server}/results.json?limit=50&offset={off}"
        with urllib.request.urlopen(url, timeout=30) as resp:
            page = json.load(resp)
        batch = page.get("runs", [])
        runs += batch
        off += len(batch)
        if not batch or off >= page.get("total", 0):
            break
    return runs


def body(policy, rps, reps, harness_ref, tag, chaos_kw):
    b = {
        "policy": policy, "profile": PROFILE, "rps": rps, "duration": DURATION,
        "reps": reps, "harnessRef": harness_ref, "commitSha": COMMIT_SHA,
        "submittedBy": tag,
    }
    b.update(chaos_kw)
    return b


# ----- run matching / metric extraction --------------------------------------

def run_matches(r, harness_ref, tag, chaos_kw):
    """A finished run belongs to this cell-group iff tag + harness + seeds all agree."""
    if r.get("submittedBy") != tag:
        return False
    p = r.get("params") or {}
    if p.get("harnessRef") != harness_ref:
        return False
    if p.get("antagonistSeed") != chaos_kw.get("antagonistSeed"):
        return False
    if p.get("podChaosSeed") != chaos_kw.get("podChaosSeed"):
        return False
    return True


def achieved_rps(r):
    tot, reps = r.get("totalReq"), r.get("reps")
    dur = (r.get("params") or {}).get("duration")
    return tot / (reps * dur) if (tot and reps and dur) else None


def cell_points(runs, policy, harness_ref, tag, chaos_kw):
    """{rps: {'p50','errPct','achieved'}} mean-aggregated for one (policy, group)."""
    acc = defaultdict(lambda: defaultdict(list))
    for r in runs:
        if r.get("policy") != policy or not run_matches(r, harness_ref, tag, chaos_kw):
            continue
        rps = r.get("rps")
        if r.get("p50") is not None:
            acc[rps]["p50"].append(r["p50"])
        if r.get("errPct") is not None:
            acc[rps]["errPct"].append(r["errPct"])
        ach = achieved_rps(r)
        if ach is not None:
            acc[rps]["achieved"].append(ach)
    out = {}
    for rps, m in acc.items():
        if m["p50"]:
            out[rps] = {
                "p50": statistics.mean(m["p50"]),
                "errPct": statistics.mean(m["errPct"]) if m["errPct"] else 0.0,
                "achieved": statistics.mean(m["achieved"]) if m["achieved"] else rps,
            }
    return out


# ----- knee detection ---------------------------------------------------------

def detect_knee(points, grid):
    """Lowest rps where a two-point-confirmed trigger trips.

    Returns (knee_rps, edge) where edge is 'low' (trips at grid start -> extend down),
    'high' (no trip across grid -> extend up), or None (knee bracketed in interior).
    """
    xs = [g for g in grid if g in points]
    if len(xs) < 2:
        return None, "high"            # not enough data yet; treat as needs-more-up
    base = statistics.median([points[xs[0]]["p50"], points[xs[1]]["p50"]])
    for i, k in enumerate(xs):
        nxt = xs[i + 1] if i + 1 < len(xs) else None
        lat = points[k]["p50"] > LAT_MULT * base and (
            nxt is not None and points[nxt]["p50"] > LAT_MULT * base)
        err = points[k]["errPct"] > ERR_PCT and (
            nxt is not None and points[nxt]["errPct"] > ERR_PCT)
        ach = points[k]["achieved"] < ACH_FRAC * k
        if lat or err or ach:
            return k, ("low" if i == 0 else None)
    return None, "high"


def fill_grid(knee):
    """Halve around the knee: k+/-300 (div1), k+/-150 (div2). Positive, deduped, sorted."""
    pts = {knee - 300, knee - 150, knee + 150, knee + 300}
    return sorted(p for p in pts if p > 0)


# ----- submit + wait ----------------------------------------------------------

def submit_and_wait(rps_list, reps, policy, harness_ref, tag, chaos_kw, args):
    """Submit any not-yet-present rps for (policy, group), then block until all land."""
    if args.dry_run:
        for rps in rps_list:
            print("   DRY", json.dumps(body(policy, rps, reps, harness_ref, tag, chaos_kw)))
        return {}
    runs = fetch_runs(args.server)
    have = set(cell_points(runs, policy, harness_ref, tag, chaos_kw))
    todo = [r for r in rps_list if r not in have]
    for rps in todo:
        payload = body(policy, rps, reps, harness_ref, tag, chaos_kw)
        try:
            status, data = post(payload, args.server)
            print(f"   submit {policy:10} rps={rps:<5} reps={reps} -> {status} "
                  f"id={data.get('id')} ahead={data.get('ahead')}")
        except Exception as e:
            print(f"   submit {policy:10} rps={rps:<5} ERROR {e}", file=sys.stderr)

    want = set(rps_list)
    deadline = time.time() + BATCH_TIMEOUT
    while True:
        runs = fetch_runs(args.server)
        pts = cell_points(runs, policy, harness_ref, tag, chaos_kw)
        missing = want - set(pts)
        if not missing:
            return pts
        if time.time() > deadline:
            print(f"   TIMEOUT waiting on {policy} rps {sorted(missing)}; proceeding",
                  file=sys.stderr)
            return pts
        time.sleep(POLL_SECS)


def run_cell(algo, het, chaos, args):
    harness_ref, scout = HETS[het]
    chaos_kw = CHAOS[chaos]
    tag = f"{TAG_PREFIX}-{het}-{chaos}"
    grid = list(scout)
    print(f"== cell {algo} / {het} / {chaos}  (tag {tag}, harness {harness_ref})")

    # SCOUT (+ auto-extend until the knee is bracketed in the interior)
    pts = submit_and_wait(grid, SCOUT_REPS, algo, harness_ref, tag, chaos_kw, args)
    if args.dry_run:
        knee = grid[len(grid) // 2]
        print(f"   [dry] scout {grid}; assume knee~{knee}; fill {fill_grid(knee)}")
        return
    for _ in range(MAX_EXTEND):
        knee, edge = detect_knee(pts, grid)
        if edge is None:
            break
        if edge == "high":
            grid += [grid[-1] + STEP, grid[-1] + 2 * STEP]
        else:  # low: knee at the bottom, probe lower
            lows = [grid[0] - 2 * STEP, grid[0] - STEP]
            grid = sorted(set([x for x in lows if x > 0] + grid))
        print(f"   knee at {edge} edge; extending grid -> {grid}")
        pts = submit_and_wait(grid, SCOUT_REPS, algo, harness_ref, tag, chaos_kw, args)
    knee, edge = detect_knee(pts, grid)
    if knee is None:
        knee = grid[len(grid) // 2]
        print(f"   WARN knee not found after extend; defaulting to {knee}", file=sys.stderr)
    else:
        print(f"   knee = {knee} rps (edge={edge})")

    # FILL around the knee at higher reps
    fill = fill_grid(knee)
    print(f"   fill {fill} @ {FILL_REPS} reps")
    submit_and_wait(fill, FILL_REPS, algo, harness_ref, tag, chaos_kw, args)
    print(f"   cell done: {algo}/{het}/{chaos}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true", help="print plan, submit nothing")
    ap.add_argument("--server", default=SERVER, help="bench server base url")
    ap.add_argument("--only", help="one cell-group, e.g. h1-antag (all algos in it)")
    ap.add_argument("--het", help="restrict to one het (h1|h2|h3)")
    ap.add_argument("--chaos", help="restrict to one chaos (antag|pod)")
    args = ap.parse_args()

    # ordered het -> chaos -> algo so consecutive jobs share harnessRef (no fleet thrash)
    cells = []
    for het in HETS:
        if args.het and het != args.het:
            continue
        for chaos in CHAOS:
            if args.chaos and chaos != args.chaos:
                continue
            if args.only and f"{het}-{chaos}" != args.only:
                continue
            for algo in ALGOS:
                cells.append((algo, het, chaos))

    print(f"{len(cells)} cells -> {args.server}  (commit {COMMIT_SHA[:8]}, "
          f"{DURATION}s, scout {SCOUT_REPS}rep / fill {FILL_REPS}rep){'  [DRY]' if args.dry_run else ''}")
    for algo, het, chaos in cells:
        try:
            run_cell(algo, het, chaos, args)
        except Exception as e:
            print(f"!! cell {algo}/{het}/{chaos} failed: {e}", file=sys.stderr)
    print("sweep complete")


if __name__ == "__main__":
    main()
