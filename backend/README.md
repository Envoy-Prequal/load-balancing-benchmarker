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

## Contract with `19b`

The harness and the module share a stable interface (a rename in either side must be mirrored):

- namespace `prequal`; backend pods labelled `app=prequal-backend`; responder/ingress Envoy
  admin on `:9901` (where `19b`'s observability scrapes its metrics);
- images `prequal-envoy` and `prequal-backend`, built from `19b`'s `Dockerfile`;
- LB config `envoy/prequal.json` and `envoy/responder.yaml` live in `19b` and are mounted by
  these manifests; observability (`monitoring/`, `deploy/monitoring.yaml`, `deploy/grafana.yaml`)
  lives in `19b` as the module's own feature.

## Layout

- `bench/` — the driver (`run_k8s.py`, `run.py`), result comparison (`compare.py`), ingress
  Envoy template (`envoy.tmpl.yaml`)
- `deploy/` — the bench fleet (`backend.yaml`, `ingress.yaml`), load generator
  (`nighthawk-job.tmpl.yaml`), namespace, image registry, and `chaos/antagonist.py`
- `deploy/provision.*`, `deploy/inventory.ini` — Ansible testbed bring-up
- `compose.yaml` — legacy Docker-Compose path (superseded by the k3s flow)
