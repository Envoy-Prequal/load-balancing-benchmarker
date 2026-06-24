#!/usr/bin/env python3
"""Job-length sweep: does a longer service time widen prequal's edge over peak_ewma?

Hypothesis (prequal paper core): peak_ewma learns latency only from COMPLETED real
requests, so its feedback delay == the job's service time. prequal probes the responder
sidecar (cheap RIF + latency on a separate path), so its signal freshness is decoupled
from job length. Longer jobs blind peak_ewma for longer; prequal sees a dead/slow pod
immediately. Under pod-chaos this should show up as a growing peak-minus-prequal error
(and p99) gap as job length scales x1 -> x10 -> x100.

Chaos condition here is the CPU antagonist (not pod-chaos): a seeded antagonist slows
pods, so peak_ewma still only learns the slowdown one job-service-time later while
prequal's probe sees the elevated RIF/latency immediately. Same staleness mechanism,
different stressor.

All variants are the SAME light het (1:1.5:2) and SAME module commit; they differ
only in backend.yaml work magnitude (selected via harnessRef). Knee scales ~1/N, so each
variant sweeps its own sub-knee grid. Fixed grids (no scout); reps=5.

  python3 joblen_sweep.py --dry-run
  nohup python3 joblen_sweep.py > joblen.log 2>&1 &   # on daisy
"""

import argparse
import json
import sys
import time
import urllib.request
from collections import defaultdict

SERVER = "http://localhost:30443"
PROFILE = "realistic"
DURATION = 90
REPS = 5                       # 5 reps, averaged
TAG_PREFIX = "joblen0623hi"    # re-gridded for ~70% backend CPU (old grids ran idle)
COMMIT_SHA = "32012a3239c5999e0cf10c301f524f4e58052e4b"
ALGOS = ["prequal", "peak_ewma"]
ANTAGONIST_SEED = 1           # one chaos condition: CPU antagonist, no pod-chaos

# variant -> (harnessRef, rps grid). Grids chosen by MEASURED backend CPU, not the
# 1/N knee model (which was wrong: the hash multiplier's CPU cost is sublinear, so the
# old grids ran the pods idle at 17-46% CPU and the antagonist created no contention).
# From r1 CPU: x100 ~0.35%/rps (rps45->24%), x10 ~0.055%/rps (rps450->46%). These grids
# bracket ~55/72/90% CPU so the pods are actually loaded. x1 NOT run here (night anchor).
# Submitted x100 first, then x10 (queue order: longest jobs first).
VARIANTS = {
    "job100x": ("origin/exp/het-1p5-2-job100x", [120, 180, 240]),
    "job10x":  ("origin/exp/het-1p5-2-job10x", [600, 900, 1200]),
}

POLL_SECS = 30
BATCH_TIMEOUT = 3 * 3600       # x100 jobs are slow; give a batch up to 3h


def post(payload, server):
    req = urllib.request.Request(
        f"{server}/bench?async=1", data=json.dumps(payload).encode(),
        headers={"Content-Type": "application/json"}, method="POST")
    with urllib.request.urlopen(req, timeout=30) as resp:
        return resp.status, json.load(resp)


def fetch_runs(server):
    runs, off = [], 0
    while True:
        with urllib.request.urlopen(f"{server}/results.json?limit=50&offset={off}", timeout=30) as resp:
            page = json.load(resp)
        batch = page.get("runs", [])
        runs += batch
        off += len(batch)
        if not batch or off >= page.get("total", 0):
            break
    return runs


def body(policy, rps, harness_ref, tag):
    return {
        "policy": policy, "profile": PROFILE, "rps": rps, "duration": DURATION,
        "reps": REPS, "harnessRef": harness_ref, "commitSha": COMMIT_SHA,
        "submittedBy": tag, "antagonistSeed": ANTAGONIST_SEED,
    }


def have_rps(runs, policy, harness_ref, tag):
    """rps already landed for this (policy, variant, tag)."""
    have = set()
    for r in runs:
        if r.get("policy") != policy or r.get("submittedBy") != tag:
            continue
        p = r.get("params") or {}
        if p.get("harnessRef") != harness_ref or p.get("antagonistSeed") != ANTAGONIST_SEED:
            continue
        if p.get("podChaosSeed") is not None:
            continue
        if r.get("p50") is not None:
            have.add(r.get("rps"))
    return have


def submit_and_wait(grid, policy, harness_ref, tag, args):
    if args.dry_run:
        for rps in grid:
            print("   DRY", json.dumps(body(policy, rps, harness_ref, tag)))
        return
    have = have_rps(fetch_runs(args.server), policy, harness_ref, tag)
    for rps in [r for r in grid if r not in have]:
        try:
            status, data = post(body(policy, rps, harness_ref, tag), args.server)
            print(f"   submit {policy:10} rps={rps:<5} reps={REPS} -> {status} "
                  f"id={data.get('id')} ahead={data.get('ahead')}", flush=True)
        except Exception as e:
            print(f"   submit {policy:10} rps={rps:<5} ERROR {e}", file=sys.stderr, flush=True)

    want = set(grid)
    deadline = time.time() + BATCH_TIMEOUT
    while True:
        have = have_rps(fetch_runs(args.server), policy, harness_ref, tag)
        if not (want - have):
            return
        if time.time() > deadline:
            print(f"   TIMEOUT waiting on {policy} {sorted(want - have)}; proceeding",
                  file=sys.stderr, flush=True)
            return
        time.sleep(POLL_SECS)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--server", default=SERVER)
    ap.add_argument("--only", help="one variant, e.g. job10x")
    args = ap.parse_args()

    variants = [v for v in VARIANTS if not args.only or v == args.only]
    njobs = sum(len(VARIANTS[v][1]) for v in variants) * len(ALGOS)
    print(f"joblen sweep -> {args.server}  variants={variants}  "
          f"{DURATION}s x {REPS}reps, antagonist seed {ANTAGONIST_SEED}  (~{njobs} jobs)"
          f"{'  [DRY]' if args.dry_run else ''}", flush=True)
    for v in variants:
        harness_ref, grid = VARIANTS[v]
        tag = f"{TAG_PREFIX}-{v}-antag"
        for algo in ALGOS:
            print(f"== {v} / {algo}  (tag {tag}, harness {harness_ref}, grid {grid})", flush=True)
            try:
                submit_and_wait(grid, algo, harness_ref, tag, args)
                print(f"   cell done: {algo}/{v}", flush=True)
            except Exception as e:
                print(f"!! cell {algo}/{v} failed: {e}", file=sys.stderr, flush=True)
    print("joblen sweep complete", flush=True)


if __name__ == "__main__":
    main()
