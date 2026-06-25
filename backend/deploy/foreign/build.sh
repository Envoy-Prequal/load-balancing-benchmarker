#!/usr/bin/env bash
# Build + push the prequal-claude images (upstream prequal-k3s) from the prebuilt .so.
# Run on a daisy node. Expects libprequal.so + libprequal_responder.so next to this script
# (fetch from the prequal-k3s handoff — see README.md). run_k8s.py references these images
# by a fixed :dev tag, so this only needs re-running if the registry is wiped or the .so change.
set -euo pipefail
cd "$(dirname "$0")"
NERD=(sudo -n nerdctl --address /run/k3s/containerd/containerd.sock --namespace k8s.io)
REG=10.10.2.5:30500
for so in libprequal.so libprequal_responder.so; do
  [ -f "$so" ] || { echo "missing $so — fetch from the prequal-k3s handoff (see README.md)"; exit 1; }
  nm -D --defined-only "$so" | grep -q envoy_dynamic_module_on_program_init \
    || { echo "$so missing envoy_dynamic_module_on_program_init — broken/truncated"; exit 1; }
done
"${NERD[@]}" build -f foreign-ingress.Dockerfile   -t "$REG/prequal-claude-ingress:dev"   .
"${NERD[@]}" build -f foreign-responder.Dockerfile -t "$REG/prequal-claude-responder:dev" .
"${NERD[@]}" push --insecure-registry "$REG/prequal-claude-ingress:dev"
"${NERD[@]}" push --insecure-registry "$REG/prequal-claude-responder:dev"
echo "pushed prequal-claude-{ingress,responder}:dev"
