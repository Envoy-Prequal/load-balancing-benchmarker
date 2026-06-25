# prequal-claude backend responder: stock Envoy v1.38.2 + the upstream prequal-k3s
# libprequal_responder.so. Runs as the responder sidecar in front of our Node app;
# stamps x-rif / x-prequal-latency-us / x-prequal-host-id on every response.
FROM envoyproxy/envoy:v1.38.2
COPY libprequal_responder.so /envoy/extensions/libprequal_responder.so
ENV ENVOY_DYNAMIC_MODULES_SEARCH_PATH=/envoy/extensions
