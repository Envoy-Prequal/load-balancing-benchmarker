#!/usr/bin/env python3
"""Run the bench on k3s: build images, apply manifests, drive Nighthawk, collect.

Orchestration is k8s-native; config rendering, admin access, and result
summarising are reused from run.py so the Docker and k3s paths can't drift and
`compare.py` keeps working unchanged.
"""

import argparse
import csv
import datetime as dt
import json
import subprocess
import time
import urllib.parse
import urllib.request
from contextlib import contextmanager
from pathlib import Path

from run import (
    BENCH,
    HTTP_FILTERS,
    POLICIES,
    RESULTS,
    generate_config,
    get,
    post,
    summarize,
    wait_healthy,
)

NS = "prequal"
ROOT = Path(__file__).resolve().parent.parent
DEPLOY = ROOT / "deploy"
ENVOY = ROOT / "envoy"
TAG = "dev"
REGISTRY = "10.10.2.5:30500"  # testbed registry (deploy/registry.yaml)
NIGHTHAWK_CONCURRENCY = 4  # workers; sized to the Job's pinned cores
PROM_URL = "http://localhost:30090"  # Prometheus NodePort (deploy/monitoring.yaml), reachable on any node
# Capability subset labels for sidecar mode: each value is a headless Service
# (peers-<cap>) the caller role STRICT_DNS-resolves, selected by the x-proc-type
# request header. Orthogonal to the speed tier, so every subset spans fast/medium/slow
# and within-subset Prequal balancing is exercised. deploy/mesh.yaml labels its pods
# with these same cap values.
CAPS = ("a", "b")
# Backend CPU is read from the kubelet Summary API of each backend node: cumulative
# per-container counters that stay accurate under load (metrics-server does not) and
# work across nodes. Every backend `service` container is pinned to one exclusive
# core, so the available pool equals the running replica count. Reps averaging below
# 70% pool utilization are flagged in the run log.


def sh(*args, check=True, timeout=120, **kwargs):
    # Default per-call timeout so a stalled kubectl/API request fails fast instead of
    # hanging the whole run (and the server queue behind it) indefinitely.
    return subprocess.run(args, check=check, text=True, timeout=timeout, **kwargs)


def kubectl(*args, **kwargs):
    return sh("kubectl", "-n", NS, *args, **kwargs)


def prom_query(query):
    """Instant Prometheus query -> float, or None on miss/error. Best-effort: a
    time-series sample must never fail the run, so any error is swallowed to None."""
    try:
        url = PROM_URL + "/api/v1/query?" + urllib.parse.urlencode({"query": query})
        with urllib.request.urlopen(url, timeout=10) as resp:
            result = json.load(resp)["data"]["result"]
        return float(result[0]["value"][1]) if result else None
    except Exception:
        return None


# LB-side time-series signals, queried from the ingress Envoy (where all generators'
# traffic converges, so latency/throughput are already aggregated regardless of how
# many Nighthawk replicas are alive) plus the responder RIF. histogram_quantile is
# bucket-quantized, which is fine for tip onset/recovery (orders-of-magnitude jumps);
# sum_rif is the precise collapse indicator.
_ING = 'envoy_http_conn_manager_prefix="ingress_http"'
_LAT = f"rate(envoy_http_downstream_rq_time_bucket{{{_ING}}}[30s])"
TIMESERIES_COLS = ["t", "offered_rps", "p50", "p99", "p999", "sum_rif", "err_rps"]


def timeseries_sample(t):
    return {
        "t": round(t, 1),
        "offered_rps": prom_query(
            f"sum(rate(envoy_http_downstream_rq_total{{{_ING}}}[30s]))"
        ),
        "p50": prom_query(f"histogram_quantile(0.5, sum({_LAT}) by (le))"),
        "p99": prom_query(f"histogram_quantile(0.99, sum({_LAT}) by (le))"),
        "p999": prom_query(f"histogram_quantile(0.999, sum({_LAT}) by (le))"),
        "sum_rif": prom_query("sum(envoy_dynamicmodulescustom_prequal_responder_rif)"),
        "err_rps": prom_query(
            f'sum(rate(envoy_http_downstream_rq_xx{{{_ING},envoy_response_code_class="5"}}[30s]))'
        ),
    }


def backend_cpu_by_pod():
    """Cumulative CPU-microseconds of every backend `service` container, keyed by
    pod name, via the kubelet Summary API of each backend node; {} if unavailable.
    Per-pod keying makes the measurement churn-safe: a summed counter silently
    loses a killed pod's whole accumulation (its replacement restarts at ~0),
    which under-counted chaos runs by ~25%."""
    out = {}
    try:
        nodes = kubectl(
            "get",
            "nodes",
            "-l",
            "prequal/role=backend",
            "-o",
            "jsonpath={.items[*].metadata.name}",
            capture_output=True,
        ).stdout.split()
        for node in nodes:
            summary = json.loads(
                kubectl(
                    "get",
                    "--raw",
                    f"/api/v1/nodes/{node}/proxy/stats/summary",
                    capture_output=True,
                ).stdout
            )
            for pod in summary.get("pods", []):
                if pod["podRef"]["namespace"] != NS:
                    continue
                for container in pod.get("containers", []):
                    if container["name"] == "service":
                        out[pod["podRef"]["name"]] = (
                            container.get("cpu", {}).get("usageCoreNanoSeconds", 0)
                            // 1000
                        )
        return out
    except (
        subprocess.CalledProcessError,
        subprocess.TimeoutExpired,
        ValueError,
        KeyError,
    ):
        return {}


def antagonist_core_sec():
    """Cumulative core-seconds injected by a running antagonist (its :9097 metrics,
    both processes run on the control node); 0.0 when none runs, so clean runs need
    no special casing and keep their historical meaning."""
    try:
        with urllib.request.urlopen("http://localhost:9097", timeout=2) as resp:
            lines = resp.read().decode().splitlines()
        return next(
            float(line.rsplit(" ", 1)[1])
            for line in lines
            if line.startswith("antagonist_core_seconds_total")
        )
    except (OSError, ValueError, StopIteration):
        return 0.0


def backend_pool_cores(app="prequal-backend"):
    """One exclusively pinned core per running `service` replica (backend or mesh)."""
    pods = kubectl(
        "get",
        "pods",
        "-l",
        f"app={app}",
        "--field-selector=status.phase=Running",
        "-o",
        "name",
        capture_output=True,
    ).stdout.split()
    return float(len(pods))


def image_ref(image, tag):
    """Local :dev images stay bare; any other tag is served by the testbed registry."""
    return f"{image}:{TAG}" if tag == TAG else f"{REGISTRY}/{image}:{tag}"


def build(tag, push):
    # --address: build into k3s's own containerd (k8s.io namespace) so the images
    # are visible to the cluster without a registry. With --push the images are
    # registry-qualified and pushed so the other nodes can pull them.
    sock = "/run/k3s/containerd/containerd.sock"
    repo = f"{REGISTRY}/" if push else ""
    nerdctl = ("sudo", "-n", "nerdctl", "--address", sock, "--namespace", "k8s.io")
    targets = (
        ("ingress", "prequal-envoy"),
        ("backend", "prequal-backend"),
        ("mesh", "prequal-mesh"),  # sidecar: one Envoy co-loading both dynamic modules
    )
    for target, image in targets:
        ref = f"{repo}{image}:{tag}"
        # A cold Rust build is minutes, not seconds (sh's 120s default is a fail-fast
        # guard for stalled kubectl/API calls, not for builds). Give build/push their
        # own generous timeouts so a legitimate cold build can't trip the default and
        # 500 the bench server while buildkit is still finishing the image.
        sh(*nerdctl, "build", "--target", target, "-t", ref, str(ROOT), timeout=1800)
        if push:
            sh(*nerdctl, "push", "--insecure-registry", ref, timeout=600)


def apply_configmap(name, key, path):
    """Create/update a ConfigMap from an existing file (single source, no drift)."""
    manifest = kubectl(
        "create",
        "configmap",
        name,
        f"--from-file={key}={path}",
        "--dry-run=client",
        "-o",
        "yaml",
        capture_output=True,
    ).stdout
    kubectl("apply", "-f", "-", input=manifest)


def render_ingress_envoy(out_dir, policy):
    """Reuse run.py's policy substitution, then point the cluster at the k8s Service."""
    generate_config(out_dir, policy)  # writes out_dir/envoy.yaml with the policy
    cfg = out_dir / "envoy.yaml"
    cfg.write_text(
        cfg.read_text().replace(
            "address: service", f"address: backend.{NS}.svc.cluster.local"
        )
    )
    return cfg


def render_manifest(path, tag):
    """Manifests pin :dev; a CI run rewrites the refs to the registry's sha tag."""
    text = (DEPLOY / path).read_text()
    for image in ("prequal-backend", "prequal-envoy", "prequal-mesh"):
        text = text.replace(f"image: {image}:{TAG}", f"image: {image_ref(image, tag)}")
    return text


def render_mesh_envoy(out_dir, policy):
    """Render the merged caller+responder config: one peers-<cap> STRICT_DNS cluster +
    one x-proc-type route per capability, reusing run.py's policy/filter substitutions."""
    route = """\
                        - match:
                            prefix: "/"
                            headers:
                              - name: x-proc-type
                                string_match: {{ exact: "{cap}" }}
                          route: {{ cluster: peers-{cap} }}
"""
    cluster = """\
    - name: peers-{cap}
      connect_timeout: 1s
      type: STRICT_DNS
      dns_lookup_family: V4_ONLY
      circuit_breakers:
        thresholds:
          - max_connections: 16384
            max_pending_requests: 16384
            max_requests: 16384
      # Cluster hygiene (exp/mesh-hygiene): same OD + active-HC block as the
      # reverse-proxy exp/cluster-hygiene branch, per PEER cluster on EVERY caller.
      # Note the mesh cost asymmetry vs the central ingress: OD sacrifices ~5
      # consecutive 5xx per CALLER per dead pod, and each caller health-checks
      # every peer of both cap clusters (~N^2/2s fleet-wide /healthz churn).
      outlier_detection:
        consecutive_5xx: 5
        interval: 2s
        base_ejection_time: 10s
        max_ejection_percent: 50
      health_checks:
        - timeout: 1s
          interval: 2s
          unhealthy_threshold: 2
          healthy_threshold: 1
          http_health_check:
            path: /healthz
      load_balancing_policy:
        policies:
{policy_block}
      load_assignment:
        cluster_name: peers-{cap}
        endpoints:
          - lb_endpoints:
              - endpoint:
                  address:
                    socket_address:
                      address: peers-{cap}.{ns}.svc.cluster.local
                      port_value: 3000
"""
    routes = "".join(route.format(cap=c) for c in CAPS)
    clusters = "".join(
        cluster.format(cap=c, ns=NS, policy_block=POLICIES[policy].rstrip("\n"))
        for c in CAPS
    )
    config = (
        (BENCH / "mesh.tmpl.yaml")
        .read_text()
        .replace("###ROUTES###", routes.rstrip("\n"))
        .replace("###CLUSTERS###", clusters.rstrip("\n"))
        .replace("###HTTP_FILTER###", HTTP_FILTERS.get(policy, ""))
    )
    cfg = out_dir / "mesh.yaml"
    cfg.write_text(config)
    return cfg


def reset_fleet(app, manifest, deps, image_tag):
    """Bring up a fresh work fleet (called per rep, so reps are independent). Fleet state
    survives a rep — timed-out requests keep computing, so queues drain for minutes and
    overload leaves heaps near the memory limit — and a rolling image swap can deadlock on
    the zero-headroom fleet (every pinned core occupied + hard topology spread). Scaling to
    zero first clears both and avoids the deadlock; the apply restores the manifest replica
    counts. Tolerant of a not-yet-created fleet. `app` is the pod label, `manifest` the
    fleet file, `deps` the Deployments to scale/await (backend tiers or mesh tier x cap)."""
    sh("kubectl", "-n", NS, "scale", "deploy", *deps, "--replicas=0", check=False)
    sh(
        "kubectl",
        "-n",
        NS,
        "wait",
        "--for=delete",
        "pod",
        "-l",
        f"app={app}",
        "--timeout=180s",
        check=False,
        timeout=240,
    )
    kubectl("apply", "-f", "-", input=render_manifest(manifest, image_tag))
    for dep in deps:
        # 600s, not 300s: all pods restart at once on ~98%-packed nodes, so under startup
        # contention the slow tier can take >5 min to pass readiness; the old 300s
        # intermittently dropped runs with a rollout-status timeout.
        kubectl("rollout", "status", f"deploy/{dep}", "--timeout=600s", timeout=660)


def teardown_other_topology(topology):
    """The two topologies share the backend nodes and both size to the full core
    pool, so a leftover fleet from the other topology makes this one unschedulable
    (every pod Pending until rollout-status times out). Scale the other fleet to 0
    before deploying; tolerant of the deployments not existing."""
    if topology == "sidecar":
        other = ["ingress", "backend-fast", "backend-medium", "backend-slow"]
        label = "prequal-backend"
    else:
        other = [f"mesh-{t}-{c}" for t in ("fast", "medium", "slow") for c in CAPS]
        label = "prequal-mesh"
    kubectl("scale", "deploy", *other, "--replicas=0", check=False)
    kubectl(
        "wait", "--for=delete", "pod", "-l", f"app={label}",
        "--timeout=180s", check=False, timeout=240,
    )


def reset_backends(image_tag):
    """Fresh reverse-proxy backend fleet (three work tiers)."""
    reset_fleet(
        "prequal-backend",
        "backend.yaml",
        ("backend-fast", "backend-medium", "backend-slow"),
        image_tag,
    )


def drain_backends(timeout=180):
    """Between reps WITHOUT recreating the fleet: stop residual load and wait for the
    backend in-flight queues to drain so reps don't overlap. Recreating the fleet per rep
    (reset_backends) costs a full scale-to-0 + delete + rollout (~2-3 min) every rep, which
    dominates multi-rep wall-clock; instead the fleet persists, any leftover generator is
    scaled to 0, and we poll the fleet's total in-flight (sum of responder RIF) until it
    settles near zero -- i.e. timed-out requests have finished computing and the backlog is
    gone. The probe pool ages out (max_age_ms) during the wait, and the next rep's
    /reset_counters zeroes the LB-side counters, so the next rep is still an independent
    sample. Best-effort throughout: a Prometheus miss reads as drained, and on timeout we
    log and proceed rather than block the queue."""
    kubectl("delete", "job", "nighthawk", "--ignore-not-found", check=False)
    # fixed-rps path has no generator deploy (it uses a Job); dynamic path scales its own
    # nighthawk-gen to 0 on exit -- this is a tolerant backstop for any residual load.
    kubectl("scale", "deploy/nighthawk-gen", "--replicas=0", check=False)
    deadline = time.monotonic() + timeout
    low = 0
    while time.monotonic() < deadline:
        rif = prom_query("sum(envoy_dynamicmodulescustom_prequal_responder_rif)")
        # two consecutive near-zero reads => backlog truly cleared, not a transient dip
        low = low + 1 if (rif is None or rif <= 1.0) else 0
        if low >= 2:
            return
        time.sleep(3)
    print(f"drain: in-flight did not settle within {timeout}s; proceeding anyway")


@contextmanager
def port_forward(target, *ports):
    # an orphaned forward from a killed run would block the bind
    local = ports[0].split(":")[0]
    subprocess.run(["fuser", "-k", f"{local}/tcp"], check=False, capture_output=True)
    proc = subprocess.Popen(["kubectl", "-n", NS, "port-forward", target, *ports])
    try:
        yield
    finally:
        proc.terminate()


def wait_fleet(expected, timeout=240):
    """wait_healthy() gates healthy == total and stability; re-poll it until the
    ingress STRICT_DNS has also resolved the full fleet, so the first rep cannot
    run against a partial member set."""
    deadline = time.monotonic() + timeout
    while True:
        total = wait_healthy()
        if total >= expected:
            return total
        if time.monotonic() > deadline:
            raise RuntimeError(f"fleet never fully resolved: {total}/{expected}")
        time.sleep(2)


def render_nighthawk(
    rps,
    duration,
    target="http://ingress:10000/work",
    header=None,
    protocol_args="--protocol http2",
):
    """Nighthawk's --rps is per worker: the requested aggregate is split evenly. `target`
    and `header` select the topology: reverse-proxy hits the ingress with no header;
    sidecar hits the mesh ClusterIP with a --request-header x-proc-type:<cap> and h1 +
    max-requests-per-connection (see nighthawk-job.tmpl.yaml) so kube-proxy's
    per-connection L4 balancing spreads entry over all mesh pods instead of pinning a
    handful of long-lived h2 connections."""
    header_arg = f"--request-header {header} " if header else ""
    return (
        (DEPLOY / "nighthawk-job.tmpl.yaml")
        .read_text()
        .replace("###RPS###", str(rps // NIGHTHAWK_CONCURRENCY))
        .replace("###DURATION###", str(duration))
        .replace("###CONCURRENCY###", str(NIGHTHAWK_CONCURRENCY))
        .replace("###HEADER###", header_arg)
        .replace("###TARGET###", target)
        .replace("###PROTOCOL_ARGS###", protocol_args)
    )


def render_loadgen_deploy(per_pod_rps, duration):
    """Nighthawk generator Deployment: one open-loop worker per replica at the per-pod
    quantum. loadgen.py varies the aggregate offered rps by scaling the replica count.
    Pods run the full window (+buffer) so a resurrected replica generates until run end.
    """
    return (
        (DEPLOY / "nighthawk-deploy.tmpl.yaml")
        .read_text()
        .replace("###PERPOD_RPS###", str(int(per_pod_rps)))
        .replace("###DURATION###", str(int(duration)))
    )


def nighthawk_apply(job):
    """Apply the Nighthawk Job and block until its pod is Running, i.e. the load is
    about to start. Opening the backend-CPU window here (rather than before apply)
    excludes pod scheduling/image-pull/container-start from the measured interval, so
    the utilization is averaged over ~the load window and not diluted by Job startup."""
    kubectl("delete", "job", "nighthawk", "--ignore-not-found")
    kubectl("apply", "-f", "-", input=job)
    deadline = time.monotonic() + 300
    while time.monotonic() < deadline:
        phase = kubectl(
            "get",
            "pods",
            "-l",
            "job-name=nighthawk",
            "-o",
            "jsonpath={.items[*].status.phase}",
            capture_output=True,
        ).stdout
        if "Running" in phase or "Succeeded" in phase:
            return
        time.sleep(1)


def nighthawk_collect():
    """Wait for the Nighthawk Job to FINISH and return its result object from the pod
    logs. Nighthawk can exit non-zero (connection-pool drain timeout under load) after
    it has already emitted valid result JSON, so accept complete OR failed and read the
    logs either way rather than only on success. Polls at 2s so the CPU window closes
    close to the real load end (the snapshot is taken right after this returns)."""
    deadline = time.monotonic() + 3600
    while time.monotonic() < deadline:
        cond = kubectl(
            "get",
            "job",
            "nighthawk",
            "-o",
            "jsonpath={.status.conditions[*].type}",
            capture_output=True,
        ).stdout
        if "Complete" in cond or "Failed" in cond:
            break
        time.sleep(2)
    logs = kubectl("logs", "job/nighthawk", capture_output=True).stdout
    # Logs merge Nighthawk's stderr (info lines, a protobuf-text bootstrap dump) with
    # the stdout JSON, so scan for the object that actually parses as the result.
    decoder, i = json.JSONDecoder(), logs.find("{")
    while i != -1:
        try:
            obj, _ = decoder.raw_decode(logs[i:])
            if "results" in obj:
                return obj
        except ValueError:
            pass
        i = logs.find("{", i + 1)
    raise RuntimeError("nighthawk: no result JSON in logs")


@contextmanager
def antagonist(seed, duration, out_dir):
    """Drive the seeded antagonist for the span of the reps (no-op without a seed).
    Started only after the fleet is up — its pod capture must not see a rollout —
    and terminated afterwards (SIGTERM runs its StressChaos cleanup)."""
    if seed is None:
        yield
        return
    with (out_dir / "antagonist.log").open("w") as log:
        proc = subprocess.Popen(
            [
                "python3",
                str(DEPLOY / "chaos" / "antagonist.py"),
                "--seed",
                str(seed),
                "--duration",
                str(duration),
            ],
            stdout=log,
            stderr=subprocess.STDOUT,
        )
    try:
        yield
    finally:
        # Teardown must never fail the run. The antagonist removes its own StressChaos
        # on SIGTERM; this is a backstop. Chaos Mesh finalizers can stall a blocking
        # delete for minutes, so fire it and don't wait (objects GC asynchronously, and
        # the next rep's fresh fleet is unaffected by stale chaos on deleted pods).
        proc.terminate()
        try:
            proc.wait(timeout=60)
        except subprocess.TimeoutExpired:
            proc.kill()
        kubectl(
            "delete",
            "stresschaos",
            "-l",
            "antagonist=1",
            "--ignore-not-found",
            "--wait=false",
            check=False,
        )


@contextmanager
def reaper(seed, duration, out_dir, selector="app=prequal-backend"):
    """Drive seeded pod-churn (random backend pod-kills via Chaos Mesh PodChaos)
    for the span of a rep; no-op without a seed. Same lifecycle contract as
    antagonist(): started after the fleet is up, SIGTERM runs its own cleanup,
    and the label delete here is a non-blocking backstop. `selector` picks the
    victim pool (mesh fleets pass app=prequal-mesh)."""
    if seed is None:
        yield
        return
    with (out_dir / "reaper.log").open("w") as log:
        proc = subprocess.Popen(
            [
                "python3",
                str(DEPLOY / "chaos" / "reaper.py"),
                "--seed",
                str(seed),
                "--duration",
                str(duration),
                "--selector",
                selector,
            ],
            stdout=log,
            stderr=subprocess.STDOUT,
        )
    try:
        yield
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=30)
        except subprocess.TimeoutExpired:
            proc.kill()
        kubectl(
            "delete",
            "podchaos",
            "-l",
            "reaper=1",
            "--ignore-not-found",
            "--wait=false",
            check=False,
        )


@contextmanager
def loadgen(args, duration, out_dir):
    """Drive the seeded dynamic-load controller for the span of a rep: it scales the
    nighthawk-gen Deployment to follow the profile (+ optional jitter), so offered rps
    varies over the window. Same lifecycle contract as antagonist()/reaper(): started
    after the fleet is up, SIGTERM scales the generator fleet to 0, and the scale-to-0
    here is a backstop so no generator bleeds load into the next rep."""
    cmd = [
        "python3",
        str(DEPLOY / "chaos" / "loadgen.py"),
        "--duration",
        str(duration),
        "--per-pod-rps",
        str(args.per_pod_rps),
        "--seed",
        str(args.loadgen_seed),
        "--jitter-rps",
        str(args.jitter_rps),
        "--jitter-interval",
        str(args.jitter_interval),
    ]
    cmd += (
        ["--profile", args.load_profile]
        if args.load_profile
        else ["--base-rps", str(args.base_rps)]
    )
    with (out_dir / "loadgen.log").open("w") as log:
        proc = subprocess.Popen(cmd, stdout=log, stderr=subprocess.STDOUT)
    try:
        yield
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=30)
        except subprocess.TimeoutExpired:
            proc.kill()
        kubectl("scale", "deploy/nighthawk-gen", "--replicas=0", check=False)


def run_dynamic(args):
    """Dynamic-load run: instead of one fixed-rps Nighthawk Job, a scalable Nighthawk
    Deployment whose replica count loadgen.py varies over time, so the offered rps
    ramps over the window (e.g. past the tip and back, to probe onset vs recovery).
    Since the load is non-stationary a single end-of-run percentile is meaningless, so
    the measurement is a Prometheus time-series (LB-side latency + responder RIF +
    offered/error rates) sampled every 5s into time_series.csv. Mirrors run()'s fleet
    setup; the existing single-Job path is left untouched for comparable fixed-rps runs.
    """
    policy, profile, reps = args.policy, args.profile, args.reps
    timestamp = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    out_dir = RESULTS / f"{policy}-{profile}-dyn-{timestamp}"
    out_dir.mkdir(parents=True, exist_ok=True)

    sh("kubectl", "apply", "-f", str(DEPLOY / "namespace.yaml"))
    apply_configmap("responder", "responder.yaml", ENVOY / "responder.yaml")
    apply_configmap("prequal", "prequal.json", ENVOY / "prequal.json")
    apply_configmap(
        "ingress-envoy", "envoy.yaml", render_ingress_envoy(out_dir, policy)
    )
    kubectl("apply", "-f", "-", input=render_manifest("ingress.yaml", args.image_tag))
    kubectl("rollout", "restart", "deploy/ingress")
    kubectl("rollout", "status", "deploy/ingress", "--timeout=300s", timeout=360)
    # The generator fleet (replicas 0); loadgen.py owns the count. Pods run duration+120
    # so a late-resurrected replica keeps generating until the window closes.
    kubectl(
        "apply",
        "-f",
        "-",
        input=render_loadgen_deploy(args.per_pod_rps, args.duration + 120),
    )

    replicas = 0
    # wait_healthy() (inside wait_fleet) reads the ingress admin via this forward, and
    # the Prometheus offered/error rates are LB-side, so the forward spans the reps.
    with port_forward("svc/ingress", "9901:9901"):
        # Deploy the fleet ONCE (see run()); reps stay independent via drain_backends().
        reset_backends(args.image_tag)
        replicas = wait_fleet(int(backend_pool_cores()))
        for i in range(reps):
            dest = out_dir / f"rep{i:02d}" if reps > 1 else out_dir
            dest.mkdir(parents=True, exist_ok=True)
            if i > 0:
                drain_backends()  # clear the previous rep's backlog so reps don't overlap
            with (
                antagonist(args.antagonist_seed, args.duration + 120, dest),
                reaper(args.pod_chaos_seed, args.duration + 120, dest),
                loadgen(args, args.duration, dest),
            ):
                start = time.monotonic()
                with (dest / "time_series.csv").open("w", newline="") as f:
                    writer = csv.DictWriter(f, fieldnames=TIMESERIES_COLS)
                    writer.writeheader()
                    while True:
                        t = time.monotonic() - start
                        if t >= args.duration:
                            break
                        writer.writerow(timeseries_sample(t))
                        f.flush()
                        time.sleep(min(5.0, args.duration - (time.monotonic() - start)))
            print(
                f"rep {i + 1}/{reps}: {dest}  time_series.csv ({sum(1 for _ in (dest / 'time_series.csv').open()) - 1} samples)"
            )

    kubectl("delete", "deploy", "nighthawk-gen", "--ignore-not-found", check=False)
    print(f"=> {replicas} backends, {reps} dynamic rep(s) in {out_dir}")


def drive_rep(dest, pool, duration, job):
    """One Nighthawk run of `job` against an already-up fleet, with the admin :9901
    already port-forwarded: reset counters, apply the load, accumulate `service`-container
    CPU over the offered-load window (churn-safe per-pod increment sampling), then collect
    + write summary/raw JSON to `dest`. Returns the backend_cpu pct_alloc (None if the
    kubelet counter was unavailable)."""
    dest.mkdir(parents=True, exist_ok=True)
    try:  # admin calls are best-effort — the result comes from the
        post("/reset_counters")  # Nighthawk logs, not the Envoy counters
    except OSError:
        pass
    nighthawk_apply(job)  # blocks until the load pod is Running
    cpu_prev, ant0, clock0 = (
        backend_cpu_by_pod(),
        antagonist_core_sec(),
        time.monotonic(),
    )
    # CPU is accumulated as per-pod counter increments sampled every ~15s over the load
    # window (not two endpoint snapshots): under pod churn a killed pod's counter vanishes
    # and its replacement restarts at ~0, so endpoint deltas under-count; per-pod
    # increments lose at most the victim's final <=15s. New pods count from ~0 (= their
    # in-window use). Without churn this sums to exactly the old two-snapshot delta.
    cpu_ok, cpu_acc = bool(cpu_prev), 0
    t_end = clock0 + duration
    while True:
        remaining = t_end - time.monotonic()
        if remaining <= 0:
            break
        time.sleep(min(15.0, remaining))
        cur = backend_cpu_by_pod()
        if not cur:
            continue  # transient kubelet error; resync on next sample
        if cpu_prev:
            for pod_name, usec in cur.items():
                prev_usec = cpu_prev.get(pod_name)
                cpu_acc += (
                    max(0, usec - prev_usec) if prev_usec is not None else usec
                )
        cpu_prev = cur
    ant1, clock1 = antagonist_core_sec(), time.monotonic()
    nighthawk = nighthawk_collect()  # drains the backlog; counters already taken
    try:  # the rep's Envoy counters; reset above, snapshotted after
        stats = get("/stats", timeout=10)
    except OSError:
        stats = ""
    summary = summarize(nighthawk)
    summary["duration_s"] = next(
        (
            float(str(r["execution_duration"]).rstrip("s"))
            for r in nighthawk["results"]
            if r.get("name") == "global" and "execution_duration" in r
        ),
        0.0,
    )
    if cpu_ok and pool > 0 and summary["duration_s"] > 0:
        # Mean service-container CPU during the offered-load window, from the kubelet
        # usageCoreNanoSeconds counter (what `kubectl top` reads), accumulated per pod
        # (churn-safe, see the sampling loop). The window brackets exactly the load --
        # NOT Job completion, which lags load end by ~3x while Nighthawk drains the
        # backlog (that dilution once read a saturated fleet as ~38%). Each service is
        # capped at one core, so pct_alloc <= 100%. The antagonist burns in the service
        # cgroup, so it's counted here (real load) and reported separately.
        window_s = clock1 - clock0
        cores = cpu_acc / 1e6 / window_s
        summary["backend_cpu"] = {
            "cores": round(cores, 2),
            "antagonist_cores": round((ant1 - ant0) / window_s, 2),
            "pct_alloc": round(100 * cores / pool, 1),
        }
    if stats:
        (dest / "envoy_stats.txt").write_text(stats)
    (dest / "nighthawk.json").write_text(json.dumps(nighthawk, indent=2))
    (dest / "summary.json").write_text(json.dumps(summary, indent=2))
    return summary.get("backend_cpu", {}).get("pct_alloc")


def run(args):
    policy, profile, reps = args.policy, args.profile, args.reps
    timestamp = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    out_dir = RESULTS / f"{policy}-{profile}-{topology_suffix(args)}{timestamp}"
    out_dir.mkdir(parents=True, exist_ok=True)

    sh("kubectl", "apply", "-f", str(DEPLOY / "namespace.yaml"))
    apply_configmap("prequal", "prequal.json", ENVOY / "prequal.json")

    if args.topology == "sidecar":
        run_sidecar(args, out_dir)
    else:
        run_reverse_proxy(args, out_dir)


def topology_suffix(args):
    """`sidecar-` tags sidecar result dirs; reverse-proxy keeps the historical name so
    compare.py and existing result sets are unaffected."""
    return "sidecar-" if args.topology == "sidecar" else ""


def run_reverse_proxy(args, out_dir):
    """Standalone ingress Envoy reverse-proxying the backend fleet (default topology)."""
    policy, reps = args.policy, args.reps
    teardown_other_topology("reverse-proxy")
    apply_configmap("responder", "responder.yaml", ENVOY / "responder.yaml")
    apply_configmap(
        "ingress-envoy", "envoy.yaml", render_ingress_envoy(out_dir, policy)
    )

    kubectl("apply", "-f", "-", input=render_manifest("ingress.yaml", args.image_tag))
    kubectl("rollout", "restart", "deploy/ingress")  # pick up the new policy ConfigMap
    kubectl("rollout", "status", "deploy/ingress", "--timeout=300s", timeout=360)

    job = render_nighthawk(args.rps, args.duration)
    replicas = 0
    with port_forward("svc/ingress", "9901:9901"):
        # Deploy the backend fleet ONCE, not per rep: a full scale-to-0 + delete + rollout
        # each rep cost ~2-3 min and dominated multi-rep wall-clock. The fleet persists;
        # reps stay independent via drain_backends() (stop load + wait the in-flight queues
        # to clear) + the per-rep /reset_counters below. The antagonist/reaper still restart
        # per rep (reseeded identically; the reaper's kills are self-healed by the deploy).
        reset_backends(args.image_tag)
        pool = backend_pool_cores()
        replicas = wait_fleet(int(pool))
        for i in range(reps):
            dest = out_dir / f"rep{i:02d}" if reps > 1 else out_dir
            dest.mkdir(parents=True, exist_ok=True)
            if i > 0:
                drain_backends()  # clear the previous rep's backlog so reps don't overlap
            with (
                antagonist(args.antagonist_seed, args.duration + 120, dest),
                reaper(args.pod_chaos_seed, args.duration + 120, dest),
            ):
                cpu = drive_rep(dest, pool, args.duration, job)
            warn = "  WARN <70%" if cpu is not None and cpu < 70 else ""
            print(f"rep {i + 1}/{reps}: {dest}  backend_cpu={cpu}% of alloc{warn}")
    print(f"=> {replicas} backends, {reps} rep(s) in {out_dir}")


def run_sidecar(args, out_dir):
    """Collapsed mesh tier: no standalone ingress and no `backend` cluster — every pod
    runs the merged caller+responder Envoy. Same per-rep methodology as reverse-proxy
    (fresh fleet + seeded antagonist), but one Nighthawk Job is driven per capability
    (static x-proc-type header) against the dumb `mesh` ClusterIP, which kube-proxy
    L4-round-robins across the mesh pods' :10000."""
    policy, reps = args.policy, args.reps
    deps = [f"mesh-{tier}-{cap}" for tier in ("fast", "medium", "slow") for cap in CAPS]
    teardown_other_topology("sidecar")
    apply_configmap("mesh-envoy", "mesh.yaml", render_mesh_envoy(out_dir, policy))

    pool = 0
    for i in range(reps):
        rep_dir = out_dir / f"rep{i:02d}" if reps > 1 else out_dir
        rep_dir.mkdir(parents=True, exist_ok=True)
        # Fresh mesh fleet PER REP (see run_reverse_proxy); reset before the antagonist
        # so its pod capture never sees a rollout.
        reset_fleet("prequal-mesh", "mesh.yaml", deps, args.image_tag)
        pool = backend_pool_cores("prequal-mesh")
        # The rep runs len(CAPS) Nighthawk Jobs back to back, so the antagonist and
        # reaper must span them all (each window is ~duration + Job startup/drain).
        span = args.duration * len(CAPS) + 120
        with (
            antagonist(args.antagonist_seed, span, rep_dir),
            reaper(args.pod_chaos_seed, span, rep_dir, selector="app=prequal-mesh"),
        ):
            # Each pod's merged Envoy serves both roles on one :9901; port-forward one pod
            # (re-resolved per rep — the fleet is fresh) for best-effort stats. The result
            # itself comes from the Nighthawk logs, so a single pod's admin is enough.
            mesh_pod = kubectl(
                "get", "pods", "-l", "app=prequal-mesh",
                "-o", "jsonpath={.items[0].metadata.name}", capture_output=True,
            ).stdout.strip()
            with port_forward(f"pod/{mesh_pod}", "9901:9901"):
                for cap in CAPS:
                    dest = rep_dir / f"cap-{cap}"
                    job = render_nighthawk(
                        args.rps, args.duration,
                        target="http://mesh:10000/work", header=f"x-proc-type:{cap}",
                        protocol_args="--protocol http1 --max-requests-per-connection 100",
                    )
                    cpu = drive_rep(dest, pool, args.duration, job)
                    warn = "  WARN <70%" if cpu is not None and cpu < 70 else ""
                    print(
                        f"rep {i + 1}/{reps} cap={cap}: {dest}  "
                        f"backend_cpu={cpu}% of alloc{warn}"
                    )
    print(f"=> {int(pool)} mesh pods, {reps} rep(s) x {len(CAPS)} cap(s) in {out_dir}")


def main():
    ap = argparse.ArgumentParser(description="k3s bench driver")
    sub = ap.add_subparsers(dest="cmd", required=True)
    builder = sub.add_parser("build", help="build + load the images into k3s")
    builder.add_argument("--tag", default=TAG)
    builder.add_argument(
        "--push", action="store_true", help="push to the testbed registry"
    )
    runner = sub.add_parser("run", help="apply, drive Nighthawk, collect")
    runner.add_argument("--policy", default="prequal")
    runner.add_argument("--profile", default="realistic")
    runner.add_argument("--reps", type=int, default=1)
    runner.add_argument(
        "--image-tag", default=TAG, help="registry sha tag from `build --push`"
    )
    runner.add_argument("--rps", type=int, default=4000, help="aggregate offered rps")
    runner.add_argument("--duration", type=int, default=60, help="seconds per rep")
    runner.add_argument(
        "--antagonist-seed",
        type=int,
        help="run the seeded CPU antagonist for the span of the reps",
    )
    runner.add_argument(
        "--pod-chaos-seed",
        type=int,
        help="run seeded pod-churn (random pod-kills, Chaos Mesh) during the reps",
    )
    # Dynamic-load mode: a scalable Nighthawk Deployment driven by loadgen.py instead
    # of one fixed-rps Job. Triggered by --load-profile or --base-rps; measured as a
    # Prometheus time-series (time_series.csv) since the offered load is non-stationary.
    runner.add_argument(
        "--load-profile",
        help="dynamic load: path to a 't_sec target_rps' schedule (ramps offered rps over the window)",
    )
    runner.add_argument(
        "--base-rps",
        type=int,
        help="dynamic load: constant target rps when no --load-profile (use with --jitter-rps)",
    )
    runner.add_argument(
        "--per-pod-rps",
        type=int,
        default=1000,
        help="dynamic load: rps per Nighthawk replica (the kill/resurrect quantum)",
    )
    runner.add_argument(
        "--jitter-rps",
        type=int,
        default=0,
        help="dynamic load: seeded +/- jitter added to the target rps",
    )
    runner.add_argument(
        "--jitter-interval",
        type=float,
        default=30.0,
        help="dynamic load: seconds between jitter refreshes",
    )
    runner.add_argument(
        "--loadgen-seed",
        type=int,
        default=0,
        help="dynamic load: seed for the jitter RNG",
    )
    runner.add_argument(
        "--topology",
        choices=("reverse-proxy", "sidecar"),
        default="reverse-proxy",
        help="reverse-proxy: standalone ingress + backend fleet; "
        "sidecar: collapsed mesh tier (LB on every pod)",
    )
    sub.add_parser("down", help="delete the namespace")
    args = ap.parse_args()

    if args.cmd == "build":
        build(args.tag, args.push)
    elif args.cmd == "run":
        if args.load_profile is not None or args.base_rps is not None:
            run_dynamic(args)
        else:
            run(args)
    else:
        sh("kubectl", "delete", "namespace", NS, "--ignore-not-found")


if __name__ == "__main__":
    main()
