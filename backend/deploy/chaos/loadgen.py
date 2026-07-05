#!/usr/bin/env python3
"""Dynamic load controller for the multi-Nighthawk generator fleet. Varies the
AGGREGATE offered rps over a run by scaling the `nighthawk-gen` Deployment: each
replica is an independent open-loop Nighthawk at a fixed per-pod rps, so killing a
replica drops the aggregate by one quantum and resurrecting one adds it back.

Two composable, reproducible controls:
  * a deterministic load PROFILE -- a `t_seconds target_rps` schedule (one point per
    line, '#' comments allowed), linearly interpolated between points, so you can ramp
    past the tip and back down to probe onset vs recovery (hysteresis).
  * seeded random JITTER on top -- every --jitter-interval the target is nudged by a
    seeded amount in [-jitter-rps, +jitter-rps], i.e. random kill/resurrect noise.

Use either or both: --profile alone is a clean schedule; --base-rps with --jitter-rps
is steady-state-with-noise; --profile with --jitter-rps is a schedule with churn.

target_rps -> replicas = round(target / per_pod_rps). The count is re-evaluated every
TICK seconds; the Deployment is rescaled only when the target replica count changes.
Scaling actions are logged with timestamps. On exit (SIGTERM included) the fleet is
scaled back to 0 so it never bleeds load into the next rep."""

import argparse
import random
import signal
import subprocess
import sys
import time

NS = "prequal"
DEPLOY = "nighthawk-gen"
TICK = 5.0  # seconds between target re-evaluations (matches the Prometheus scrape interval)


def kc(args, **kw):
    return subprocess.run(["kubectl", "-n", NS, *args], text=True, check=False, **kw)


def scale(replicas):
    kc(
        ["scale", f"deploy/{DEPLOY}", f"--replicas={replicas}"],
        stdout=subprocess.DEVNULL,
    )


def load_profile(path):
    """Parse 't_sec target_rps' lines into a sorted list of (t, rps) points."""
    points = []
    with open(path) as f:
        for line in f:
            line = line.split("#", 1)[0].strip()
            if not line:
                continue
            t, rps = line.split()
            points.append((float(t), float(rps)))
    if not points:
        raise ValueError(f"empty load profile: {path}")
    return sorted(points)


def interp(points, t):
    """Linear interpolation of the profile at time t, clamped to the endpoints."""
    if t <= points[0][0]:
        return points[0][1]
    if t >= points[-1][0]:
        return points[-1][1]
    for (t0, r0), (t1, r1) in zip(points, points[1:]):
        if t0 <= t <= t1:
            f = (t - t0) / (t1 - t0) if t1 > t0 else 0.0
            return r0 + f * (r1 - r0)
    return points[-1][1]


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--duration", type=float, default=600, help="seconds")
    ap.add_argument(
        "--per-pod-rps",
        type=float,
        default=1000.0,
        help="rps per Nighthawk replica (the quantum)",
    )
    ap.add_argument("--profile", help="path to a 't_sec target_rps' schedule file")
    ap.add_argument(
        "--base-rps", type=float, default=0.0, help="constant target when no --profile"
    )
    ap.add_argument(
        "--jitter-rps",
        type=float,
        default=0.0,
        help="seeded +/- jitter added to the target",
    )
    ap.add_argument(
        "--jitter-interval",
        type=float,
        default=30.0,
        help="seconds between jitter refreshes",
    )
    ap.add_argument("--seed", type=int, default=0, help="seed for the jitter RNG")
    a = ap.parse_args()
    signal.signal(
        signal.SIGTERM, lambda *_: sys.exit(0)
    )  # SIGTERM -> finally (scale to 0)

    points = load_profile(a.profile) if a.profile else None
    rng = random.Random(a.seed)
    src = a.profile if a.profile else f"constant {a.base_rps:.0f}"
    print(
        f"loadgen: src={src} per_pod={a.per_pod_rps:.0f} "
        f"jitter=+/-{a.jitter_rps:.0f}@{a.jitter_interval:.0f}s seed={a.seed} "
        f"dur={a.duration:.0f}s",
        flush=True,
    )
    start = time.monotonic()
    cur_replicas = -1
    jitter = 0.0
    next_jitter = 0.0
    try:
        while True:
            t = time.monotonic() - start
            if t >= a.duration:
                break
            base = interp(points, t) if points else a.base_rps
            if a.jitter_rps and t >= next_jitter:
                jitter = rng.uniform(-a.jitter_rps, a.jitter_rps)
                next_jitter = t + a.jitter_interval
            target = max(0.0, base + jitter)
            replicas = max(0, round(target / a.per_pod_rps))
            if replicas != cur_replicas:
                scale(replicas)
                print(
                    f"[{t:6.0f}s] target={target:7.0f} rps -> {replicas} pods",
                    flush=True,
                )
                cur_replicas = replicas
            time.sleep(TICK)
    finally:
        scale(0)
        print("loadgen: scaled to 0", flush=True)


if __name__ == "__main__":
    main()
