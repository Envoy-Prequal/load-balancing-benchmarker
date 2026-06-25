# prequal-claude ingress: stock Envoy contrib-v1.38.2 + the upstream prequal-k3s
# libprequal.so (HTTP-filter dynamic module). No rebuild of the .so — just packaged so
# k8s can load it from the module search path. Config comes from a ConfigMap at runtime.
FROM envoyproxy/envoy:contrib-v1.38.2
COPY libprequal.so /envoy/extensions/libprequal.so
ENV ENVOY_DYNAMIC_MODULES_SEARCH_PATH=/envoy/extensions
