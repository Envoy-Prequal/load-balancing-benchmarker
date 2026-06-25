# prequal-claude — running the upstream prequal-k3s LB on our fleet

The `*-claude` harness policies run the upstream **prequal-k3s** load balancer (an Envoy
HTTP-filter dynamic module written by a separate Claude agent) on our existing fleet, so it
can be benchmarked head-to-head against our `prequal` (an Envoy *LB-policy* dynamic module).

## How it differs from our prequal
| | our `prequal` | `prequal-claude` (prequal-k3s) |
|---|---|---|
| extension point | `load_balancing_policies.dynamic_modules` | `filters.http.dynamic_modules` |
| probing | side-channel prober/responder (own RPC) | native `send_http_callout` + header piggyback |
| topology | 1 cluster | 2 clusters (`backend` + `backend_probe`) |
| backend signal | `responder_rif` (Prometheus) | `x-rif`/`x-prequal-latency-us`/`x-prequal-host-id` headers |

## Usage — interchangeable with our policies
```
/bench policy=prequal        ...   # ours (LB-policy module)
/bench policy=prequal-claude ...   # upstream prequal-k3s
```
Same fleet, same load, same nighthawk. `run_k8s.py` detects the `-claude` suffix and swaps the
ingress + responder to the prequal-claude images/configs; the `service`/app container and the
work model stay identical. The same `.so` also serves `least_request-claude`, `peak_ewma-claude`,
and `random-claude`. Config is paper §4 defaults with the §4.1 sinkhole guard + idle backstop
zeroed for parity with our prequal — see `envoy/foreign-ingress.tmpl.yaml`.

## Images
`10.10.2.5:30500/prequal-claude-{ingress,responder}:dev`, built by `build.sh` from the prebuilt
`.so` (upstream artifacts, not built from this repo). Fixed `:dev` tag — referenced directly,
not built per-commit. The bench server still builds `prequal-backend` per-commit for the app
container, so pass any recent 19b `commitSha`/`branch`.

## Rebuild (only if the registry is wiped or the .so change)
1. Fetch the `.so` into this directory:
   `scp envoy@ai-playground:/home/envoy/claude/prequal-k3s/handoff/libprequal*.so .`
   (sizes: `libprequal.so` 802576, `libprequal_responder.so` 713264)
2. `./build.sh` on a daisy node.
