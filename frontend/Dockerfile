# Bench runner. Needs a 19b clone mounted at /srv/19b, the dedicated bench key, and
# ssh_config (defines the `daisy` bench host). If the clone's origin is a local path,
# mount that path too so `git fetch` works:
#   docker run -d --name bench-server -p 8443:8443 \
#     -e HTTPS=false -e GRAFANA_URL=http://host.docker.internal:3000 \
#     -v $PWD/ssh_config:/root/.ssh/config:ro \
#     -v $PWD/bench_ed25519:/root/.ssh-keys/bench_ed25519:ro \
#     -v $PWD/19b:/srv/19b bench-server
FROM node:22
RUN apt-get update && apt-get install -y --no-install-recommends python3 rsync && rm -rf /var/lib/apt/lists/* \
    && git config --global --add safe.directory /srv/19b
WORKDIR /srv
COPY package*.json ./
RUN npm ci
COPY server.js README.md ./
EXPOSE 8443
CMD ["node", "server.js"]
