# Prequal benchmarking harness

The internal k3s load-testing harness for the [prequal](https://github.com/Envoy-Prequal/envoy-prequal)
Envoy load-balancer module. It deploys a synthetic backend fleet, drives open-loop load
with Nighthawk, injects CPU contention with a seeded antagonist, and collects per-rep
latency + CPU utilization for comparing LB policies.

This repo is **internal**; the prequal module (`19b`) is the product and has no dependency on
it. The dependency runs one way: the harness builds and tests `19b`.

## How it's driven

The harness is not run by hand against production — it's orchestrated by the **bench server**
(separate `benchmarking` repo, runs in-cluster on the testbed control node). For each request
the server:

1. checks out `19b` at the commit under test (provides `crates/`, `service/`, `Dockerfile`,
   `envoy/` configs, `monitoring/`),
2. overlays this harness (`bench/`, the fleet manifests in `deploy/`) on top,
3. rsyncs the combined tree to the testbed, builds the images, and runs:

```
bench/run_k8s.py build --tag <sha> --push
bench/run_k8s.py run --policy <policy> --image-tag <sha> [--reps N --rps R --duration S --antagonist-seed K]
```

`bench/run_k8s.py` imports shared helpers from `bench/run.py`; `bench/compare.py` renders the
results table.

Two topologies are selectable with `--topology` (default `reverse-proxy`): a standalone ingress
Envoy reverse-proxying the backend fleet, or `sidecar` — the collapsed mesh tier where every pod
runs ONE merged Envoy playing both the caller LB and responder roles (so the LB runs on every
replica and pays out of the pod's own CPU budget). The sidecar path drives one Nighthawk Job per
capability subset (`x-proc-type` header) against the `mesh` ClusterIP, writing per-cap results under
`cap-a/`, `cap-b/`:

```
bench/run_k8s.py run --policy <policy> --topology sidecar --image-tag <sha> [--reps N ...]
```

Sidecar mode needs a third image, `prequal-mesh`, built from `19b`'s `Dockerfile` `--target mesh`
(one Envoy co-loading both dynamic modules); `build` produces it alongside `prequal-envoy`/
`prequal-backend`, so the overlaid `19b` tree must carry that mesh target.

## Contract with `19b`

The harness and the module share a stable interface (a rename in either side must be mirrored):

- namespace `prequal`; backend pods labelled `app=prequal-backend`; responder/ingress Envoy
  admin on `:9901` (where `19b`'s observability scrapes its metrics);
- images `prequal-envoy`, `prequal-backend`, and (sidecar) `prequal-mesh`, built from `19b`'s
  `Dockerfile` (`--target ingress`/`backend`/`mesh`);
- LB config `envoy/prequal.json` and `envoy/responder.yaml` live in `19b` and are mounted by
  these manifests; observability (`monitoring/`, `deploy/monitoring.yaml`, `deploy/grafana.yaml`)
  lives in `19b` as the module's own feature.

## Layout

- `bench/` — the driver (`run_k8s.py`, `run.py`), result comparison (`compare.py`), ingress
  Envoy template (`envoy.tmpl.yaml`), merged sidecar Envoy template (`mesh.tmpl.yaml`)
- `deploy/` — the bench fleet (`backend.yaml`, `ingress.yaml`, sidecar `mesh.yaml`), load generator
  (`nighthawk-job.tmpl.yaml`), namespace, image registry, and `chaos/antagonist.py`
- `deploy/provision.*`, `deploy/inventory.ini` — Ansible testbed bring-up
- `compose.yaml` — legacy Docker-Compose path (superseded by the k3s flow)
