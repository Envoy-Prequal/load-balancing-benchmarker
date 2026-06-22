#!/usr/bin/env python3
"""Submit the 3-policy fixed-rps sweep to the bench server (http://100.92.3.67:30443).

The server runs one rps per request, serialized through a queue, and aggregates each
run into /results.json (p50/p95/p99/p999, errPct, cpu). This is the client-side loop
that enqueues the whole grid; graph the result with plot.py.

  python3 bench/submit_sweep.py --dry-run          # print the request bodies, send nothing
  python3 bench/submit_sweep.py --only peak_ewma:2000   # submit a single validation job
  python3 bench/submit_sweep.py                     # submit the full sweep (36 jobs)
"""

import argparse
import json
import sys
import urllib.request

SERVER = "http://100.92.3.67:30443"
HARNESS_REF = "origin/exp/no-per-rep-rescale"
BRANCH = "main"  # latest origin/main, server checks out HEAD at run time
PROFILE = "realistic"
DURATION = 90
SUBMITTED_BY = "claude-sweep-hi2"
POLICIES = ["least_request", "peak_ewma", "prequal"]
# rps -> reps. Coarse low end (2700/3300/3900), dense across the knee
# (4000-4300 step 100). All single-rep.
GRID = {
    2700: 1, 3300: 1, 3900: 1,
    4000: 1, 4100: 1, 4200: 1, 4300: 1,
}


def body(policy, rps, reps, commit_sha=None, submitted_by=SUBMITTED_BY,
         antagonist_seed=None, pod_chaos_seed=None, duration=DURATION):
    b = {
        "policy": policy,
        "profile": PROFILE,
        "rps": rps,
        "duration": duration,
        "reps": reps,
        "harnessRef": HARNESS_REF,
        "submittedBy": submitted_by,
    }
    if commit_sha:  # pin exact code; server checks out detached HEAD (branch ignored)
        b["commitSha"] = commit_sha
    else:
        b["branch"] = BRANCH
    if antagonist_seed is not None:  # seeded CPU antagonist for the span of the reps
        b["antagonistSeed"] = antagonist_seed
    if pod_chaos_seed is not None:   # seeded pod-churn (Chaos Mesh PodChaos) during reps
        b["podChaosSeed"] = pod_chaos_seed
    return b


def post(payload):
    req = urllib.request.Request(
        f"{SERVER}/bench?async=1",
        data=json.dumps(payload).encode(),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=30) as resp:
        return resp.status, json.load(resp)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true", help="print bodies, send nothing")
    ap.add_argument("--only", help="submit a single job, e.g. peak_ewma:2000")
    ap.add_argument("--policy", help="restrict to one policy (default: all)")
    ap.add_argument("--commit-sha", help="pin exact 19b commit (else latest origin/main)")
    ap.add_argument("--submitted-by", default=SUBMITTED_BY, help="results filter tag")
    ap.add_argument("--antagonist-seed", type=int, help="seeded CPU antagonist during reps")
    ap.add_argument("--pod-chaos-seed", type=int, help="seeded pod-churn (PodChaos) during reps")
    ap.add_argument("--grid", help="comma rps list (else default grid), reps=1 each")
    ap.add_argument("--duration", type=int, default=DURATION, help="per-rep seconds")
    args = ap.parse_args()

    grid = ({int(x): 1 for x in args.grid.split(",")} if args.grid else GRID)
    if args.only:
        pol, rps = args.only.split(":")
        jobs = [(pol, int(rps), grid[int(rps)])]
    else:
        pols = [args.policy] if args.policy else POLICIES
        jobs = [(p, rps, reps) for p in pols for rps, reps in grid.items()]

    code = args.commit_sha or f"branch {BRANCH}"
    chaos = (f" antag={args.antagonist_seed}" if args.antagonist_seed is not None else "") + \
            (f" podchaos={args.pod_chaos_seed}" if args.pod_chaos_seed is not None else "")
    print(f"{len(jobs)} job(s) -> {SERVER} (harness {HARNESS_REF}, {code}, "
          f"{args.duration}s, submittedBy={args.submitted_by}{chaos})")
    for pol, rps, reps in jobs:
        payload = body(pol, rps, reps, args.commit_sha, args.submitted_by,
                       args.antagonist_seed, args.pod_chaos_seed, args.duration)
        if args.dry_run:
            print("DRY", json.dumps(payload))
            continue
        try:
            status, data = post(payload)
            print(f"{pol:14} rps={rps:<4} reps={reps}  -> {status} id={data.get('id')} "
                  f"ahead={data.get('ahead')}")
        except Exception as e:
            print(f"{pol:14} rps={rps:<4} reps={reps}  -> ERROR {e}", file=sys.stderr)


if __name__ == "__main__":
    main()
