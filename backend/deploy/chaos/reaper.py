#!/usr/bin/env python3
"""Pod-churn chaos for the backend fleet. Kills one random backend pod at seeded
exponential intervals via a Chaos Mesh PodChaos (action: pod-kill, grace 0); the
Deployment controller replaces it, so replicas keep dying and reappearing for the
whole run. Kill *times* are fully deterministic by --seed; the victim is picked by
seeded index over the sorted currently-Running pods, so the target sequence is
reproducible to the extent the fleet state evolves identically (replacement pod
names differ run to run). The first kill is held back ~15s so the antagonist's
startup pod capture sees a stable fleet. Removes its PodChaos objects on exit,
SIGTERM included."""

import argparse
import json
import random
import signal
import subprocess
import sys
import time

NS = "prequal"
DEFAULT_SELECTOR = "app=prequal-backend"
FIRST_KILL_DELAY = 15.0  # let the antagonist capture a stable fleet first
DEVNULL = subprocess.DEVNULL


def kc(args, **kw):
    return subprocess.run(["kubectl", "-n", NS, *args], text=True, check=False, **kw)


def pods(selector):
    r = kc(
        [
            "get",
            "pods",
            "-l",
            selector,
            "--field-selector=status.phase=Running",
            "-o",
            "jsonpath={.items[*].metadata.name}",
        ],
        capture_output=True,
    )
    return sorted(r.stdout.split())


def manifest(i, pod):
    return json.dumps(
        {
            "apiVersion": "chaos-mesh.org/v1alpha1",
            "kind": "PodChaos",
            "metadata": {
                "name": f"reaper-{i}",
                "namespace": NS,
                "labels": {"reaper": "1"},
            },
            "spec": {
                "action": "pod-kill",
                "mode": "one",
                "gracePeriod": 0,
                "selector": {"pods": {NS: [pod]}},
            },
        }
    )


def cleanup():
    kc(["delete", "podchaos", "-l", "reaper=1", "--ignore-not-found"], stdout=DEVNULL)
    print("reaper: cleaned up", flush=True)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--seed", type=int, default=0)
    ap.add_argument("--duration", type=float, default=3600, help="seconds")
    ap.add_argument(
        "--mean-interval", type=float, default=45.0, help="mean seconds between kills"
    )
    ap.add_argument(
        "--selector",
        default=DEFAULT_SELECTOR,
        help="pod label selector to kill from (mesh fleets use app=prequal-mesh)",
    )
    a = ap.parse_args()
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))  # SIGTERM -> finally
    rng = random.Random(a.seed)
    start = time.monotonic()
    print(
        f"reaper: seed {a.seed}, mean interval {a.mean_interval:.0f}s, "
        f"{a.duration:.0f}s",
        flush=True,
    )
    i = 0
    t = FIRST_KILL_DELAY + rng.expovariate(1.0 / a.mean_interval)
    try:
        while t < a.duration:
            dt = start + t - time.monotonic()
            if dt > 0:
                time.sleep(dt)
            names = pods(a.selector)
            if names:
                victim = names[rng.randrange(len(names))]
                kc(["apply", "-f", "-"], input=manifest(i, victim), stdout=DEVNULL)
                print(f"[{t:6.0f}s] kill {victim} ({len(names)} running)", flush=True)
                i += 1
            t += rng.expovariate(1.0 / a.mean_interval)
        dt = start + a.duration - time.monotonic()
        if dt > 0:
            time.sleep(dt)
    finally:
        cleanup()


if __name__ == "__main__":
    main()
