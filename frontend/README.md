# Bench Runner

Small server to run benchmarks on a device remotely for consistent benches. Uses git to navigate repo and then runs bench in the specified state using `python bench/run.py --extensive` from within the repo.

- Main bench assets and tooling live under `19b/`, this is just the repo itself.
- Root `server.js` is a simple entry point for running the benchmarks remotely.


## Quick Start

### Configure the benchmark host

Replace `benchuser` in `ssh_config` and `deploy.yaml` with the SSH account
on the client node. Set `HostName` in the configuration you use to the
node address reachable from the container. In `deploy.yaml`, set the
checkout path and the `repo` volume's `hostPath` to the same directory
on that node. Keep the container mount at `/srv/19b`.

Set `HARNESS_REPO` to the Git URL of the harness containing `bench/` and
`deploy/` before the first run. For Kubernetes, add it to the bench-server
container's `env` in `deploy.yaml`. For SSH, replace `gitlab.example.org`
in the ConfigMap with the Git host for your deploy key. If a local
`harness/` checkout exists, update its `origin` remote as well.

### Run locally

1. `git clone https://github.com/Envoy-Prequal/envoy-prequal.git 19b`
2. `npm install`
3. `node server.js`

## Endpoints

- `GET /`: simple HTML UI to submit `/bench`, download `/results`, and view `/table`.
- `GET /ping`: health check, returns `{ ok: true }`.
- `POST /bench`: runs a benchmark and returns a zip of the latest result directory.
	- JSON body:
		- `policy` (string, default `prequal`) -> forwarded as `--policy` to `python bench/run.py --extensive`.
		- `profile` (string, default `realistic`) -> forwarded as `--profile` to `python bench/run.py --extensive`.
		- `topology` (string, default `reverse-proxy`) -> `reverse-proxy` (standalone ingress Envoy) or `sidecar` (collapsed caller+responder mesh on every pod); forwarded as `--topology` only when not the default.
		- `commitSha` (string | null) -> if provided, server fetches and checks out that commit in detached HEAD.
		- `branch` (string, default `main`) -> used when `commitSha` is empty; server checks out latest commit on `origin/<branch>`.
		- `qRif` (number | null) -> per-run override of `envoy/prequal.json` `q_rif`, patched into the branch's config before it is applied.
		- `loadProfile` (string | null) -> variable-rps schedule, one `t_sec rps` per line. When set, the run uses the dynamic multi-Nighthawk load generator (offered rps follows the profile, measured as a Prometheus time-series) instead of a fixed `rps`; defaults its harness to the loadgen branch.
		- `perPodRps` (number | null) -> rps per Nighthawk replica (the kill/resurrect quantum) for a `loadProfile` run.
	- Handling details:
		- Requests are serialized through a queue so only one benchmark runs at a time.
		- Server runs `git fetch --tags origin` once per request and prunes local history before checkout.
		- If `policy === "prequal"`, the latest results directory is renamed to include the current commit SHA.
		- Response is a streamed zip of the latest results directory; `404` if no results are found.
- `GET /results`: streams a zip of the full `bench/results` directory.
- `GET /table`: runs `python bench/compare.py` and returns a plain-text comparison table.
- `GET /readme`: returns the workspace `README.md` as `text/markdown`.
