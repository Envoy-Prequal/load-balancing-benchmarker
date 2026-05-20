# Bench Runner

Small workspace for running and collecting load-balancing benchmarks.

- Main bench assets and tooling live under `19b/`.
- Root `server.js` is a simple entry point for local experimentation.


## Quick Start

Replace the example Git URL with your repository URL.

1. `git clone git@gitlab.example.org:team/benchmarking.git`
2. `npm install`
3. `node server.js`

See `19b/README.md` for detailed benchmark instructions.

## Endpoints

- `GET /ping`: health check, returns `{ ok: true }`.
- `POST /bench`: run a benchmark and return a zip of the latest result. JSON body supports `policy` (default `prequal`), `profile` (default `realistic`), and `commitTag` (only valid with the default profile).
- `GET /results`: download a zip of all benchmark results.
