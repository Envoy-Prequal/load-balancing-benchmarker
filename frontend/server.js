const path = require("path");
const fs = require("fs");
const https = require("https");
const express = require("express");
const archiver = require("archiver");
const { spawn } = require("child_process");
const { createProxyMiddleware } = require('http-proxy-middleware');

const app = express();

app.use(
  '/grafana',
  createProxyMiddleware({
    target: process.env.GRAFANA_URL || "http://localhost:3000",
    // Keep the browser's Host header: Grafana's CSRF check rejects requests whose
    // Origin does not match it ("origin not allowed").
    changeOrigin: false,
    ws: true,
    pathRewrite: (path, req) => req.originalUrl,
  })
);

app.use(express.json());

const PORT = Number(process.env.PORT || 8443);
const USE_HTTPS = (process.env.HTTPS || "true").toLowerCase() !== "false";
const CERT_KEY_PATH = process.env.CERT_KEY_PATH || path.join(process.cwd(), "certs", "privkey.pem");
const CERT_PATH = process.env.CERT_PATH || path.join(process.cwd(), "certs", "fullchain.pem");

const DEFAULT_PROFILE = "realistic";
const DEFAULT_POLICY = "prequal";
const DEFAULT_BRANCH = "main";
const DEFAULT_TOPOLOGY = "reverse-proxy"; // vs "sidecar" (collapsed caller+responder mesh)

// The benchmark executes on the k3s testbed; BENCH_HOST is the ssh destination of its
// control node (see ssh_config for the host entry and key).
const BENCH_HOST = process.env.BENCH_HOST || "daisy";
const SSH_OPTS = ["-o", "BatchMode=yes"];
const REMOTE_REPO = "bench-ci"; // dedicated tree on the bench host, synced per request

// The harness (orchestration: driver + bench fleet manifests) is a separate internal
// repo, pinned at HARNESS_REF and overlaid onto the commit under test. Everything else
// (crates, synthetic service, envoy configs, Dockerfile, monitoring) comes from the
// commit's own 19b tree. 19b has no dependency on the harness; the harness builds 19b.
const HARNESS_REPO =
  process.env.HARNESS_REPO ||
  "git@gitlab.example.org:team/benchmarkingrepo.git";
// Unspecified harness ref always resolves to main HEAD (freshly fetched per run);
// override per-run with the `harnessRef` field.
const HARNESS_REF = "origin/main";
// Variable-rps (dynamic load) runs need the harness that has run_dynamic + loadgen.py
// + the nighthawk Deployment. Until that's merged to harness main, a load-profile run
// defaults its harness to this branch (still overridable via the harnessRef field).
const LOADGEN_HARNESS_REF = "origin/multi-nighthawk-loadgen";
const HARNESS_REPO_DIR = path.join(process.cwd(), "harness");
const HARNESS_OVERLAY = ["bench", "deploy"]; // merged onto the 19b checkout (no --delete)

const REPO_DIR = path.join(process.cwd(), "19b");
const BENCH_DIR = path.join(REPO_DIR, "bench");
const RESULTS_DIR = path.join(BENCH_DIR, "results");
const README_PATH = path.join(process.cwd(), "README.md");

class RequestQueue {
  constructor() {
    this.tail = Promise.resolve();
  }

  enqueue(task) {
    const run = this.tail.then(task, task);
    this.tail = run.catch(() => undefined);
    return run;
  }
}

const requestQueue = new RequestQueue();

// --- live job progress -------------------------------------------------------
// Coarse state of the in-flight benchmark, read by GET /progress (which bypasses
// the queue) so the UI can show a live progress bar. Results themselves are only
// ever served when the whole run finishes, so the bar never implies partial data.
let job = null;
const MAX_LOG_LINES = 80;
// Append a line to the current job's rolling log tail (shown live in the UI).
function logLine(line) {
  if (!job) return;
  line = line.replace(/\x1b\[[0-9;?]*[A-Za-z]/g, "").replace(/\s+$/, ""); // strip ANSI + trailing ws
  if (!line) return;
  job.log.push(line);
  if (job.log.length > MAX_LOG_LINES) job.log.splice(0, job.log.length - MAX_LOG_LINES);
}
const PHASE_LABELS = {
  checkout: "Checking out & assembling tree",
  build: "Building images",
  run: "Running benchmark",
  collect: "Collecting results",
  done: "Complete",
  error: "Failed",
};

function startJob(params, id, submittedBy) {
  job = { id: id ?? null, submittedBy: submittedBy || null, phase: "checkout", params, startedAt: Date.now(), endedAt: null, error: null, log: [] };
}
function jobPhase(phase) {
  if (job) job.phase = phase;
}
function finishJob(phase, error) {
  if (job) { job.phase = phase; job.endedAt = Date.now(); job.error = error || null; }
}
function estimateTotalSec({ reps, duration, topology } = {}) {
  const r = Number(reps) || 1;
  const d = Number(duration) || 60;
  const caps = topology === "sidecar" ? 2 : 1; // sidecar drives one Nighthawk per capability
  // checkout+build, then per-rep (caps × nighthawk + fresh-fleet reset), then collect.
  return 150 + r * (caps * d + 180) + 45;
}

// --- scheduled-run queue -----------------------------------------------------
// The testbed runs one benchmark at a time. POST /bench appends to this queue and
// returns immediately; a single worker (pump) drains it in order, so the page can
// schedule several runs, show them with ETAs (GET /progress), and remove pending
// ones (DELETE /queue/:id). The run that is currently executing is the live `job`
// (not in the queue); only not-yet-started runs are removable.
let nextQueueId = 1;
// Two FIFO lanes: pipeline (priority) runs drain before UI runs, FIFO within each
// lane. Two arrays make "pipeline takes priority" structural and enqueue O(1) — no
// scan-and-insert. Execution order is simply priorityQueue then normalQueue; the
// only O(n) op is removing an arbitrary id (DELETE /queue/:id), which is inherent.
const priorityQueue = [];
const normalQueue = [];
let draining = false;

// Pending runs in execution order (active run excluded — it is the live `job`).
function pendingRuns() {
  return priorityQueue.length ? priorityQueue.concat(normalQueue) : normalQueue;
}

function enqueueRun(params, priority, submittedBy) {
  // A completion promise so synchronous callers (the CI pipeline curls /bench and
  // waits for the result zip) can await the run; async UI callers ignore it.
  let resolve, reject;
  const done = new Promise((res, rej) => { resolve = res; reject = rej; });
  done.catch(() => {}); // async callers don't await — keep it from being "unhandled"
  const item = { id: nextQueueId++, params, enqueuedAt: Date.now(), priority: !!priority, submittedBy: submittedBy || null, done, resolve, reject };
  (priority ? priorityQueue : normalQueue).push(item);
  pump();
  return item;
}

async function pump() {
  if (draining) return;
  draining = true;
  try {
    let item;
    while ((item = priorityQueue.shift() || normalQueue.shift())) {
      cancelRequested = false;
      startJob(item.params, item.id, item.submittedBy);
      try {
        const resultPath = await executeRun(item.params);
        finishJob("done");
        item.resolve(resultPath);
      } catch (error) {
        finishJob("error", cancelRequested ? "Cancelled by user" : error.message);
        item.reject(error);
        logWithTimestamp(cancelRequested ? "Run cancelled by user" : "Scheduled run failed", error);
      }
    }
  } finally {
    draining = false;
  }
}

// Each pending run starts once the active run plus everything ahead of it finish,
// using the same coarse per-run estimate the progress bar uses.
function queueView() {
  let lead = 0;
  if (job && job.phase !== "done" && job.phase !== "error") {
    lead = Math.max(0, estimateTotalSec(job.params) - (Date.now() - job.startedAt) / 1000);
  }
  return pendingRuns().map((item) => {
    const dur = estimateTotalSec(item.params);
    const startInSec = Math.round(lead);
    lead += dur;
    return { id: item.id, params: item.params, enqueuedAt: item.enqueuedAt, priority: item.priority, submittedBy: item.submittedBy, startInSec, durSec: Math.round(dur) };
  });
}

// Run one benchmark end-to-end and persist its meta.json. Scheduled runs finish
// asynchronously, so results are served from the results list (not streamed back
// to the requester); the POST only enqueues.
async function executeRun(params) {
  const benchmarkOutput = await runBenchmark(params);

  jobPhase("collect");
  logLine("── collect results ──");
  const remotePath = await getLatestResultPath(benchmarkOutput);
  if (!remotePath) throw new Error("No benchmark results found");

  let latestPath = await pullRemoteResults(remotePath);
  if (params.policy === "prequal") {
    logWithTimestamp("Renaming prequal results to include commit sha...");
    latestPath = await renamePrequalResults(latestPath);
  }

  // Persist run params so the results UI can show branch/rps/etc. branch is only
  // meaningful when the run was branch-driven (no explicit sha). For prequal, also
  // snapshot the LB tuning (the checked-out prequal.json) so probe_rate/pool_size/etc.
  // are recorded with the run and don't have to be inferred later.
  let lbConfig = null;
  if (params.policy === "prequal") {
    try { lbConfig = JSON.parse(fs.readFileSync(path.join(REPO_DIR, "envoy", "prequal.json"), "utf-8")); } catch {}
  }
  try {
    fs.writeFileSync(
      path.join(latestPath, "meta.json"),
      JSON.stringify({
        policy: params.policy, profile: params.profile, commitSha: params.commitSha,
        branch: params.commitSha ? null : params.branch,
        topology: params.topology,
        rps: params.rps, reps: params.reps, duration: params.duration,
        antagonistSeed: params.antagonistSeed, podChaosSeed: params.podChaosSeed ?? null,
        submittedBy: job && job.submittedBy,
        harnessRef: params.harnessRef || null,
        lbConfig,
      })
    );
  } catch (e) {
    logWithTimestamp("Failed to write meta.json", e.message);
  }
  return latestPath;
}

function wrapQueued(handler) {
  return (req, res) => {
    requestQueue.enqueue(async () => {
      try {
        await handler(req, res);
      } catch (error) {
        logWithTimestamp("Request failed", error);
        res.status(500).json({ error: error.message, stderr: error.stderr });
      }
    });
  };
}

function logWithTimestamp(...args) {
  console.log(new Date().toISOString(), ...args);
}

// Run a subprocess, streaming its output line-by-line into the job log (so the UI
// can show what's happening live) while still buffering the full stdout/stderr to
// return — keeping the same resolve/reject shape callers already depend on.
let currentChild = null;     // in-flight subprocess (killed by POST /cancel)
let cancelRequested = false; // set by /cancel so the worker labels the failure
function execFileAsync(command, args, options = {}) {
  return new Promise((resolve, reject) => {
    const child = spawn(command, args, options);
    currentChild = child;
    let stdout = "", stderr = "", pending = "";
    const feed = (text) => {
      pending += text;
      let i;
      while ((i = pending.indexOf("\n")) >= 0) {
        let line = pending.slice(0, i);
        pending = pending.slice(i + 1);
        if (line.includes("\r")) line = line.slice(line.lastIndexOf("\r") + 1); // collapse \r progress
        logLine(line);
      }
    };
    child.stdout.on("data", (b) => { const t = b.toString(); stdout += t; feed(t); });
    child.stderr.on("data", (b) => { const t = b.toString(); stderr += t; feed(t); });
    child.on("error", (err) => { if (currentChild === child) currentChild = null; err.stdout = stdout; err.stderr = stderr; reject(err); });
    child.on("close", (code) => {
      if (currentChild === child) currentChild = null;
      if (pending) logLine(pending.includes("\r") ? pending.slice(pending.lastIndexOf("\r") + 1) : pending);
      if (code === 0) { resolve({ stdout, stderr }); return; }
      const err = new Error(`Command failed: ${command} ${args.join(" ")}\n${stderr}`.trim());
      err.stdout = stdout; err.stderr = stderr; err.code = code;
      reject(err);
    });
  });
}

async function ensureRepo() {
  if (!fs.existsSync(REPO_DIR)) {
    throw new Error(`Expected repo at ${REPO_DIR}. Clone it first.`);
  }

  const gitDir = path.join(REPO_DIR, ".git");
  if (!fs.existsSync(gitDir)) {
    throw new Error(`Expected git repo at ${REPO_DIR}`);
  }
}

// Refresh the harness clone to `ref` (default HARNESS_REF); clones it on first use.
async function ensureHarnessRepo(ref = HARNESS_REF) {
  if (!fs.existsSync(path.join(HARNESS_REPO_DIR, ".git"))) {
    await execFileAsync("git", ["clone", HARNESS_REPO, HARNESS_REPO_DIR]);
  }
  await execFileAsync(
    "git",
    ["fetch", "origin", "--prune", "+refs/heads/*:refs/remotes/origin/*"],
    { cwd: HARNESS_REPO_DIR }
  );
  await execFileAsync("git", ["reset", "--hard"], { cwd: HARNESS_REPO_DIR });
  await execFileAsync("git", ["checkout", "--detach", ref], { cwd: HARNESS_REPO_DIR });
}

async function gitCheckout(commitSha, branch = DEFAULT_BRANCH, harnessRef) {
  await ensureRepo();
  await ensureHarnessRepo(harnessRef || HARNESS_REF);

  // One fetch per request: GitLab's sshd rate-limits rapid successive connections,
  // so branches, tags, pruning, and the requested commit share a single connection.
  // The explicit refspec keeps remote-tracking branches updating — fetching only a
  // commit sha would silently freeze origin/*.
  await execFileAsync(
    "git",
    [
      "fetch", "origin", "--tags", "--prune",
      "+refs/heads/*:refs/remotes/origin/*",
      ...(commitSha ? [commitSha] : []),
    ],
    { cwd: REPO_DIR }
  );

  // Drop the previous request's harness overlay
  await execFileAsync("git", ["reset", "--hard"], { cwd: REPO_DIR });
  await execFileAsync("git", ["clean", "-fd", ...HARNESS_OVERLAY], { cwd: REPO_DIR });

  if (commitSha) {
    await execFileAsync("git", ["switch", "--detach", commitSha], { cwd: REPO_DIR });
  } else {
    await execFileAsync("git", ["checkout", "-B", branch, `origin/${branch}`], { cwd: REPO_DIR });
  }

  // Overlay the harness (bench/ + bench fleet manifests) onto the 19b checkout. rsync
  // merges without --delete, so 19b's own deploy/ (observability) and bench/results
  // (pulled here) survive; the harness's pinned versions win on same-named paths.
  for (const sub of HARNESS_OVERLAY) {
    await execFileAsync("rsync", [
      "-a",
      `${path.join(HARNESS_REPO_DIR, sub)}/`,
      `${path.join(REPO_DIR, sub)}/`,
    ]);
  }
}

async function runBenchmark({ policy, profile, commitSha, branch, topology, reps, rps, duration, antagonistSeed, podChaosSeed, harnessRef, loadProfile, perPodRps, qRif, probeRate }) {
  // A load profile (variable rps over time) selects the dynamic run path, which needs
  // the loadgen harness; fall back to it when no harnessRef was given explicitly.
  const dynamic = !!(loadProfile && loadProfile.trim());
  const effHarnessRef = harnessRef || (dynamic ? LOADGEN_HARNESS_REF : null);
  logWithTimestamp(`Running benchmark with policy=${policy}, profile=${profile}, commitSha=${commitSha}, branch=${branch}, topology=${topology}, harnessRef=${effHarnessRef || HARNESS_REF}${dynamic ? " [variable-rps]" : ""}${qRif != null ? ` q_rif=${qRif}` : ""}${probeRate != null ? ` probe_rate=${probeRate}` : ""}`);
  logWithTimestamp("Checking out commit...");
  logLine(`── checkout & assemble tree (${commitSha || branch} @ harness ${effHarnessRef || HARNESS_REF}) ──`);
  await gitCheckout(commitSha, branch, effHarnessRef);

  // Per-run LB config override: patch only the given keys into the branch's prequal.json
  // before it is synced and applied as the ConfigMap (and read back for the run's meta).
  const lbOverrides = {};
  if (qRif != null) lbOverrides.q_rif = Number(qRif);
  if (probeRate != null) lbOverrides.probe_rate = Number(probeRate);
  if (Object.keys(lbOverrides).length) {
    const pj = path.join(REPO_DIR, "envoy", "prequal.json");
    const cfg = JSON.parse(fs.readFileSync(pj, "utf-8"));
    Object.assign(cfg, lbOverrides);
    fs.writeFileSync(pj, JSON.stringify(cfg, null, 2) + "\n");
    logLine(`── override ${Object.entries(lbOverrides).map(([k, v]) => `${k}=${v}`).join(" ")} in prequal.json ──`);
  }
  // Materialise the variable-rps schedule where run_k8s --load-profile expects it.
  if (dynamic) {
    fs.writeFileSync(path.join(REPO_DIR, "deploy", "chaos", "gui-profile.txt"), loadProfile.trim() + "\n");
  }

  const sha = await getCurrentCommitSha();

  // Sync the checked-out tree to a dedicated remote tree, build sha-tagged images
  // into the testbed registry, then bench them. Cargo.lock is excluded from
  // --delete because it is gitignored upstream but required by the image build.
  // bench/results is excluded so this code sync NEVER deletes results the runner
  // wrote on the bench host: without it, --delete mirrored the pod's (results-less)
  // tree onto the host and wiped any run not yet pulled back — durability bug.
  logWithTimestamp(`Syncing tree to ${BENCH_HOST}:${REMOTE_REPO}...`);
  logLine(`── sync tree to ${BENCH_HOST}:${REMOTE_REPO} ──`);
  await execFileAsync("rsync", [
    "-a", "--delete", "--exclude", ".git", "--exclude", "Cargo.lock", "--exclude", "bench/results",
    "-e", `ssh ${SSH_OPTS.join(" ")}`,
    `${REPO_DIR}/`, `${BENCH_HOST}:${REMOTE_REPO}/`,
  ]);

  logWithTimestamp(`Building images :${sha} on ${BENCH_HOST}...`);
  jobPhase("build");
  logLine(`── build images :${sha} ──`);
  await runRemote("build", "--tag", sha, "--push");

  logWithTimestamp(`Running benchmark on ${BENCH_HOST}...`);
  jobPhase("run");
  logLine("── run benchmark ──");
  try {
    const { stdout } = await runRemote(
      "run", "--policy", policy, "--profile", profile, "--image-tag", sha,
      ...(topology && topology !== "reverse-proxy" ? ["--topology", topology] : []),
      ...(reps ? ["--reps", String(reps)] : []),
      ...(dynamic
        ? ["--load-profile", `${REMOTE_REPO}/deploy/chaos/gui-profile.txt`,
           ...(perPodRps ? ["--per-pod-rps", String(perPodRps)] : [])]
        : (rps ? ["--rps", String(rps)] : [])),
      ...(duration ? ["--duration", String(duration)] : []),
      ...(antagonistSeed != null ? ["--antagonist-seed", String(antagonistSeed)] : []),
      ...(podChaosSeed != null ? ["--pod-chaos-seed", String(podChaosSeed)] : []),
    );
    return stdout;
  } catch (error) {
    logWithTimestamp("Benchmark script failed; continuing to stream latest results.");
    if (error.stderr) {
      logWithTimestamp(error.stderr.trim());
    }
    return error.stdout || "";
  }
}

function runRemote(...args) {
  return execFileAsync("ssh", [
    ...SSH_OPTS, BENCH_HOST, "python3", "-u", `${REMOTE_REPO}/bench/run_k8s.py`, ...args,
  ]);
}

async function pullRemoteResults(remotePath) {
  logWithTimestamp(`Pulling results from ${BENCH_HOST}:${remotePath}...`);
  fs.mkdirSync(RESULTS_DIR, { recursive: true });
  await execFileAsync("scp", [...SSH_OPTS, "-r", `${BENCH_HOST}:${remotePath}`, RESULTS_DIR]);
  return path.join(RESULTS_DIR, path.basename(remotePath));
}

async function runComparisonTable() {
  logWithTimestamp("Running comparison table...");
  const { stdout } = await execFileAsync("python3", ["bench/compare.py"], {
    cwd: REPO_DIR,
  });
  return stdout;
}

async function getCurrentCommitSha(length = 8) {
  const { stdout } = await execFileAsync("git", ["rev-parse", `--short=${length}`, "HEAD"], { cwd: REPO_DIR });
  return stdout.trim();
}

async function renamePrequalResults(latestPath) {
  const commitSha = await getCurrentCommitSha();

  const parentDir = path.dirname(latestPath);
  const currentName = path.basename(latestPath);
  const baseName = `prequal-${commitSha}-${currentName.substring(8)}`;
  let targetPath = path.join(parentDir, baseName);

  fs.renameSync(latestPath, targetPath);
  return targetPath;
}

// "cap(s) in " catches the sidecar run's tail line (`… rep(s) x N cap(s) in <dir>`),
// which does not contain the reverse-proxy "rep(s) in " substring.
const RESULT_MARKERS = ["rep(s) in ", "cap(s) in ", "results in ", "Errored, find error log in "];

async function getLatestResultPath(benchmarkOutput) {
  for (const line of (benchmarkOutput?.split(/\r?\n/) || []).reverse()) {
    const marker = RESULT_MARKERS.find((m) => line.includes(m));
    if (marker) {
      return line.split(marker)[1].trim();
    }
  }
  return undefined;
}

function streamPathAsZip(res, targetPath) {
  logWithTimestamp(`Streaming result from ${targetPath}...`);

  const zipName = `${path.basename(targetPath)}.zip`;
  res.setHeader("Content-Type", "application/zip");
  res.setHeader("Content-Disposition", `attachment; filename=\"${zipName}\"`);

  const archive = archiver("zip", { zlib: { level: 9 } });
  archive.on("error", (err) => {
    res.status(500).json({ error: err.message });
  });

  archive.pipe(res);

  const stat = fs.statSync(targetPath);
  if (stat.isDirectory()) {
    archive.directory(targetPath, path.basename(targetPath));
  } else {
    archive.file(targetPath, { name: path.basename(targetPath) });
  }

  archive.finalize();
}

// --- structured results listing (readable, paginated UI) ---------------------
// Result dir names: prequal-<sha>-<profile>-<ts> or <policy>-<profile>-<ts>.
function parseRunDir(name) {
  const m = name.match(/^(.*)-(\d{8}T\d{6}Z)$/);
  const ts = m ? m[2] : null;
  const parts = (m ? m[1] : name).split("-");
  let policy = parts[0], sha = null, profile;
  if (parts.length >= 3 && /^[0-9a-f]{7,40}$/i.test(parts[1])) {
    sha = parts[1]; profile = parts.slice(2).join("-");
  } else {
    profile = parts.slice(1).join("-") || null;
  }
  const iso = ts && ts.replace(/^(\d{4})(\d{2})(\d{2})T(\d{2})(\d{2})(\d{2})Z$/, "$1-$2-$3T$4:$5:$6Z");
  return { policy, sha, profile, isoTime: iso || null };
}

// Collect every <filename> a run produced, descending through the per-rep (rep*) and
// per-capability (cap-*) directory layers the topologies use: reverse-proxy writes
// rep*/<filename> (or <filename> at the root for a single rep); sidecar nests one level
// deeper — rep*/cap-*/<filename> (or cap-*/<filename> single-rep). Each file is one
// measurement, so the caller aggregates across reps and (for sidecar) capabilities.
function collectRunFiles(dir, filename) {
  const out = [];
  const walk = (d, depth) => {
    const f = path.join(d, filename);
    if (fs.existsSync(f)) out.push(f);
    if (depth === 0) return;
    let entries;
    try { entries = fs.readdirSync(d, { withFileTypes: true }); } catch { return; }
    for (const e of entries) {
      if (e.isDirectory() && (/^rep/.test(e.name) || /^cap-/.test(e.name))) {
        walk(path.join(d, e.name), depth - 1);
      }
    }
  };
  walk(dir, 2);
  return out;
}

// Aggregate a run's per-rep summary.json files into mean latency + error rate.
function aggregateRun(dir) {
  const allFiles = collectRunFiles(dir, "summary.json");
  if (!allFiles.length) return null;
  // Exclude rep 0 (the cold warm-up rep under the deploy-once harness) from all aggregates
  // and CIs when there are >2 reps. Rep 0 alone can dominate the mean (e.g. a 5-rep p99.9 of
  // 428ms is the mean of [1829, 80, 75, 77, 80] — the one cold rep). With <=2 reps we keep
  // everything (dropping one would leave too little). `reps` still reports the true count run.
  const repOf = (f) => { const m = f.match(/[/\\]rep0*(\d+)[/\\]/); return m ? parseInt(m[1], 10) : null; };
  const repSet = [...new Set(allFiles.map(repOf).filter((x) => x != null))];
  const repCount = repSet.length || allFiles.length;
  let files = allFiles;
  let warmupExcluded = false;
  if (repSet.length > 2) {
    const minRep = Math.min(...repSet);
    files = allFiles.filter((f) => repOf(f) !== minRep);
    warmupExcluded = true;
  }
  const acc = { p50: [], p95: [], p99: [], p999: [] };
  const cpuAcc = [];
  let sent = 0, r2 = 0, r3 = 0, r4 = 0, r5 = 0, n = 0;
  for (const f of files) {
    let s;
    try { s = JSON.parse(fs.readFileSync(f, "utf-8")); } catch { continue; }
    const lat = s.statistics?.["benchmark_http_client.latency_2xx"]?.percentiles_ms;
    if (lat) for (const p of Object.keys(acc)) if (lat[p] != null) acc[p].push(lat[p]);
    const c = s.counters || {};
    sent += c["upstream_rq_total"] || 0;            // requests issued (nighthawk's envoy)
    r2 += c["benchmark.http_2xx"] || 0;
    r3 += c["benchmark.http_3xx"] || 0;
    r4 += c["benchmark.http_4xx"] || 0;
    r5 += c["benchmark.http_5xx"] || 0;
    if (s.backend_cpu?.pct_alloc != null) cpuAcc.push(s.backend_cpu.pct_alloc);
    n++;
  }
  if (!n) return null;
  const mean = (a) => (a.length ? a.reduce((x, y) => x + y, 0) / a.length : null);
  // Per-metric sample statistics across reps. ci95 uses Student's t (small n); a single
  // rep has no spread so std/ci95 are 0. Surfaced as `stats` for the UI and API; the flat
  // mean fields (p50/p99/...) are kept unchanged for backward compatibility.
  const T95 = { 1: 12.706, 2: 4.303, 3: 3.182, 4: 2.776, 5: 2.571, 6: 2.447, 7: 2.365, 8: 2.306, 9: 2.262, 10: 2.228 };
  const statsOf = (a) => {
    const m = a.length;
    if (!m) return null;
    const mu = a.reduce((x, y) => x + y, 0) / m;
    const sorted = [...a].sort((x, y) => x - y);
    const median = m % 2 ? sorted[(m - 1) / 2] : (sorted[m / 2 - 1] + sorted[m / 2]) / 2;
    const variance = m > 1 ? a.reduce((s, x) => s + (x - mu) * (x - mu), 0) / (m - 1) : 0;
    const std = Math.sqrt(variance);
    const ci95 = m > 1 ? ((T95[m - 1] || 1.96) * std) / Math.sqrt(m) : 0;
    return { n: m, mean: mu, std, ci95, median, min: sorted[0], max: sorted[m - 1], cv: mu ? std / mu : 0 };
  };
  const responses = r2 + r3 + r4 + r5;
  return {
    reps: repCount,
    warmupExcluded,
    p50: mean(acc.p50), p95: mean(acc.p95), p99: mean(acc.p99), p999: mean(acc.p999),
    stats: { p50: statsOf(acc.p50), p95: statsOf(acc.p95), p99: statsOf(acc.p99), p999: statsOf(acc.p999), cpu: statsOf(cpuAcc) },
    // Real error rate: non-2xx *responses* over responses received. The old
    // (upstream_rq_total - http_2xx) counted requests still in flight when the test
    // window closed (≈ rps × mean-latency) as errors, badly inflating it under load.
    errPct: responses ? (100 * (r4 + r5)) / responses : null,
    // Requests issued but with no response by window close — an overload/backlog signal,
    // not an error; surfaced separately so it is not conflated with errPct.
    incompletePct: sent ? (100 * Math.max(0, sent - responses)) / sent : null,
    totalReq: sent,
    cpu: mean(cpuAcc),
  };
}

// Aggregate a dynamic (variable-rps) run from its per-rep time_series.csv (there is
// no summary.json). Those hold per-5s LB-side samples; report central-tendency latency
// (median over active-load samples), the integrated error rate, the offered-rps range,
// and peak fleet RIF — so the run shows in the table like a fixed-rps run.
function aggregateDynamicRun(dir) {
  const files = collectRunFiles(dir, "time_series.csv");
  if (!files.length) return null;
  const off = [], p50 = [], p99 = [], p999 = [], rif = [];
  let treq = 0, terr = 0;
  const dt = 5;
  for (const f of files) {
    let text;
    try { text = fs.readFileSync(f, "utf-8"); } catch { continue; }
    const lines = text.trim().split(/\r?\n/);
    const hdr = (lines.shift() || "").split(",");
    const ix = (k) => hdr.indexOf(k);
    for (const line of lines) {
      const c = line.split(",");
      const o = parseFloat(c[ix("offered_rps")]);
      if (!(o > 0)) continue; // skip inter-rep gaps (no load -> stale/NaN latency)
      off.push(o);
      const push = (arr, k) => { const v = parseFloat(c[ix(k)]); if (v === v) arr.push(v); };
      push(p50, "p50"); push(p99, "p99"); push(p999, "p999"); push(rif, "sum_rif");
      const e = parseFloat(c[ix("err_rps")]);
      treq += o * dt; terr += (e === e ? e : 0) * dt;
    }
  }
  if (!off.length) return null;
  // Mean over active-load samples (not median): the regression in a variable-rps run
  // shows up at the load peaks, which a median would wash out; the mean keeps them
  // visible, and a sustained tip drags it up correctly. Detail lives in the graphs.
  const mean = (a) => (a.length ? a.reduce((x, y) => x + y, 0) / a.length : null);
  return {
    reps: files.length, dynamic: true,
    p50: mean(p50), p95: null, p99: mean(p99), p999: mean(p999),
    errPct: treq ? (100 * terr) / treq : null,
    incompletePct: null, totalReq: Math.round(treq), cpu: null,
    rpsMin: Math.round(Math.min(...off)), rpsMax: Math.round(Math.max(...off)),
    rpsMean: Math.round(off.reduce((a, b) => a + b, 0) / off.length),
    sumRifMax: rif.length ? Math.round(Math.max(...rif)) : null,
  };
}

// Aggregate RPS for a run: prefer the recorded meta value, else derive it from a
// nighthawk.json (requests_per_second x concurrency) so older runs still show it.
function runRps(dir, metaRps) {
  if (metaRps != null) return metaRps;
  const files = collectRunFiles(dir, "nighthawk.json");
  const num = (x) => (x && typeof x === "object" ? Number(x.value) : Number(x));
  for (const f of files) {
    try {
      const o = JSON.parse(fs.readFileSync(f, "utf-8")).options || {};
      const rps = num(o.requests_per_second), c = num(o.concurrency);
      if (rps && c) return Math.round(rps * c);
      if (rps) return Math.round(rps);
    } catch {}
  }
  return null;
}

// prequal LB tuning. Runs record their own lbConfig now; for older runs we infer it
// from the branch (main and everything unlisted used these defaults; the temp config
// branches changed exactly one or two knobs).
const LB_DEFAULTS = { probe_rate: 2, pool_size: 16, max_age_ms: 100, q_rif: 0.75, b_reuse: 2.0, r_remove: 0.5 };
const LB_BY_BRANCH = {
  "temp-probe-rate-3": { probe_rate: 3 },
  "temp-pr3-pool21": { probe_rate: 3, pool_size: 21 },
  "temp-pool24": { pool_size: 24 },
  "temp-maxage25": { max_age_ms: 25 },
  "temp-pool24-maxage25": { pool_size: 24, max_age_ms: 25 },
};
function deriveLbConfig(branch) {
  return { ...LB_DEFAULTS, ...(LB_BY_BRANCH[branch] || {}), inferred: true };
}

// Minimal dependency-free SVG line chart (server-rendered) for the time-series view.
function svgLineChart(title, series) {
  const W = 880, H = 220, pl = 56, pr = 14, pt = 28, pb = 22;
  const all = series.flatMap((s) => s.data).filter((v) => v === v);
  let ymax = all.length ? Math.max(...all) : 1;
  ymax = ymax > 0 ? ymax * 1.1 : 1;
  const n = Math.max(...series.map((s) => s.data.length), 1);
  const x = (i) => pl + (W - pl - pr) * (n > 1 ? i / (n - 1) : 0);
  const y = (v) => pt + (H - pt - pb) * (1 - v / ymax);
  const poly = (s) => {
    const pts = s.data.map((v, i) => (v === v ? `${x(i).toFixed(1)},${y(v).toFixed(1)}` : null)).filter(Boolean).join(" ");
    return `<polyline fill="none" stroke="${s.color}" stroke-width="1.5" points="${pts}"/>`;
  };
  const legend = series.map((s, i) => `<text x="${W - pr - (series.length - i) * 78}" y="18" fill="${s.color}" font-size="11">${s.name}</text>`).join("");
  return `<div class="c"><svg viewBox="0 0 ${W} ${H}" width="100%" preserveAspectRatio="xMidYMid meet">
    <text x="${pl}" y="18" fill="#9aa4b2" font-size="12">${title}</text>${legend}
    <line x1="${pl}" y1="${pt}" x2="${pl}" y2="${H - pb}" stroke="#2a3140"/>
    <line x1="${pl}" y1="${H - pb}" x2="${W - pr}" y2="${H - pb}" stroke="#2a3140"/>
    <text x="6" y="${pt + 4}" fill="#6b7280" font-size="10">${ymax.toFixed(0)}</text>
    <text x="6" y="${H - pb}" fill="#6b7280" font-size="10">0</text>
    ${series.map(poly).join("")}
  </svg></div>`;
}

// Time-series graphs for a dynamic (variable-rps) run, rendered from time_series.csv.
app.get("/graphs", (req, res) => {
  const name = String(req.query.run || "").replace(/[^a-zA-Z0-9._-]/g, "");
  const files = name ? collectRunFiles(path.join(RESULTS_DIR, name), "time_series.csv") : [];
  if (!files.length) return res.status(404).send("No time-series data for this run.");
  const cols = ["offered_rps", "p50", "p99", "p999", "sum_rif", "err_rps"];
  const data = Object.fromEntries(cols.map((c) => [c, []]));
  for (const f of files) {
    const lines = fs.readFileSync(f, "utf-8").trim().split(/\r?\n/);
    const hdr = (lines.shift() || "").split(",");
    for (const line of lines) {
      const c = line.split(",");
      for (const col of cols) { const i = hdr.indexOf(col); data[col].push(i >= 0 ? parseFloat(c[i]) : NaN); }
    }
  }
  const charts = [
    svgLineChart("Offered RPS", [{ name: "offered", color: "#3b82f6", data: data.offered_rps }]),
    svgLineChart("Latency (ms)", [
      { name: "p50", color: "#22c55e", data: data.p50 },
      { name: "p99", color: "#f59e0b", data: data.p99 },
      { name: "p99.9", color: "#ef4444", data: data.p999 },
    ]),
    svgLineChart("Sum RIF (backend in-flight)", [{ name: "sum_rif", color: "#a855f7", data: data.sum_rif }]),
    svgLineChart("Errors (5xx / s)", [{ name: "err_rps", color: "#ef4444", data: data.err_rps }]),
  ].join("");
  res.send(`<!doctype html><html><head><meta charset="utf-8"><title>${name} — graphs</title>
<style>body{font-family:system-ui,sans-serif;background:#0b0e14;color:#e6e6e6;margin:0;padding:20px}
h1{font-size:15px;font-weight:600;word-break:break-all}.c{background:#11151f;border:1px solid #1e2430;border-radius:8px;margin:12px 0;padding:8px 4px}
a{color:#6ab3ff}</style></head><body>
<p><a href="/">← back to results</a></p><h1>${name}</h1>
<p style="color:#7a8290;font-size:12px">${files.length} rep(s), reps concatenated; x = 5s samples over the run.</p>
${charts}</body></html>`);
});

app.get("/results.json", (req, res) => {
  try {
    if (!fs.existsSync(RESULTS_DIR)) return res.json({ total: 0, offset: 0, limit: 0, runs: [] });
    const offset = Math.max(0, parseInt(req.query.offset, 10) || 0);
    const limit = Math.min(50, Math.max(1, parseInt(req.query.limit, 10) || 12));
    const names = fs.readdirSync(RESULTS_DIR, { withFileTypes: true })
      .filter((e) => e.isDirectory())
      .map((e) => e.name)
      .sort((a, b) => {
        const ta = (a.match(/(\d{8}T\d{6}Z)$/) || [, ""])[1];
        const tb = (b.match(/(\d{8}T\d{6}Z)$/) || [, ""])[1];
        return ta > tb ? -1 : ta < tb ? 1 : 0; // newest first
      });
    const runs = names.slice(offset, offset + limit).map((name) => {
      const dir = path.join(RESULTS_DIR, name);
      let meta = null;
      try { meta = JSON.parse(fs.readFileSync(path.join(dir, "meta.json"), "utf-8")); } catch {}
      const parsed = parseRunDir(name);
      const policy = (meta && meta.policy) || parsed.policy;
      return {
        name, ...parsed, ...(aggregateRun(dir) || aggregateDynamicRun(dir) || { reps: 0 }),
        branch: (meta && meta.branch) || null,
        topology: (meta && meta.topology) || null,
        submittedBy: (meta && meta.submittedBy) || null,
        rps: runRps(dir, meta && meta.rps),
        // null = unknown (pre-meta run); else {on, seed} from the recorded params
        antagonist: meta ? { on: meta.antagonistSeed != null, seed: meta.antagonistSeed ?? null } : null,
        // Full param dump for the expandable details panel. lb is the prequal tuning
        // (recorded for new runs, inferred from the branch for older ones).
        params: {
          policy, profile: (meta && meta.profile) || parsed.profile || null,
          commitSha: (meta && meta.commitSha) || parsed.sha || null,
          branch: meta ? meta.branch : null,
          harnessRef: (meta && meta.harnessRef) || "origin/main",
          reps: meta && meta.reps, duration: meta && meta.duration,
          antagonistSeed: meta ? (meta.antagonistSeed ?? null) : null,
          podChaosSeed: meta ? (meta.podChaosSeed ?? null) : null,
          submittedBy: (meta && meta.submittedBy) || null,
          lb: policy === "prequal" ? ((meta && meta.lbConfig) || deriveLbConfig(meta && meta.branch)) : null,
        },
      };
    });
    res.json({ total: names.length, offset, limit, runs });
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});

app.get("/ping", (req, res) => {
  logWithTimestamp("Received ping");
  res.json({ ok: true });
});

app.get(
  "/results",
  wrapQueued(async (req, res) => {
    streamPathAsZip(res, RESULTS_DIR);
  })
);

app.get(
  "/table",
  wrapQueued(async (req, res) => {
    const table = await runComparisonTable();
    res.type("text/plain").send(table);
  })
);

app.get("/readme", (req, res) => {
  try {
    const contents = fs.readFileSync(README_PATH, "utf-8");
    res.type("text/markdown").send(contents);
  } catch (error) {
    logWithTimestamp("Failed to read README", error);
    res.status(500).json({ error: "Failed to read README" });
  }
});

// Live progress for the UI. Deliberately NOT queued, so it answers instantly
// while a benchmark is running.
app.get("/progress", (req, res) => {
  const q = queueView();
  if (!job) return res.json({ active: false, running: false, queue: q });
  const elapsedSec = Math.round((Date.now() - job.startedAt) / 1000);
  const terminal = job.phase === "done" || job.phase === "error";
  const totalSec = estimateTotalSec(job.params);
  const percent =
    job.phase === "done" ? 100 : Math.min(99, Math.round((elapsedSec / totalSec) * 100));
  res.json({
    active: !terminal,
    running: !terminal,
    id: job.id,
    submittedBy: job.submittedBy,
    phase: job.phase,
    label: PHASE_LABELS[job.phase] || job.phase,
    percent,
    elapsedSec,
    etaSec: terminal ? 0 : Math.max(0, totalSec - elapsedSec),
    params: job.params,
    error: job.error,
    log: (job.log || []).join("\n"),
    queue: q,
  });
});

app.get("/", (req, res) => {
  res
    .status(200)
    .type("html")
    .send(`<!doctype html>
<html lang="en">
  <head>
    <meta charset="utf-8" />
    <meta name="viewport" content="width=device-width, initial-scale=1" />
    <title>Prequal Bench Runner</title>
    <style>
      :root{
        --accent:#4f46e5; --accent-2:#6366f1;
        --bg:#f1f5f9; --card:#ffffff; --ink:#0f172a; --muted:#64748b;
        --border:#e2e8f0; --ok:#16a34a; --err:#dc2626; --radius:12px;
        color-scheme:light;
      }
      *{box-sizing:border-box}
      body{margin:0;background:var(--bg);color:var(--ink);line-height:1.45;
        font-family:-apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,Helvetica,Arial,sans-serif}
      header{max-width:880px;margin:0 auto;padding:30px 24px 6px}
      h1{font-size:23px;margin:0 0 4px;letter-spacing:-.01em}
      .sub{color:var(--muted);margin:0;font-size:14px}
      main{max-width:880px;margin:0 auto;padding:16px 24px 56px;display:flex;flex-direction:column;gap:18px}
      .card{background:var(--card);border:1px solid var(--border);border-radius:var(--radius);
        padding:20px;box-shadow:0 1px 3px rgba(15,23,42,.05)}
      .grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:14px}
      .field label{display:block;font-weight:600;font-size:11px;color:var(--muted);
        margin-bottom:5px;text-transform:uppercase;letter-spacing:.04em}
      .field input{width:100%;padding:9px 11px;font-size:14px;border:1px solid var(--border);
        border-radius:8px;background:#fff;color:var(--ink);transition:border-color .15s,box-shadow .15s}
      .field input:focus{outline:none;border-color:var(--accent);box-shadow:0 0 0 3px rgba(79,70,229,.15)}
      .field input::placeholder{color:#cbd5e1}
      .actions{display:flex;gap:10px;flex-wrap:wrap;margin-top:18px;align-items:center}
      button,.btn-link{font:inherit;font-size:14px;font-weight:600;padding:10px 16px;border-radius:9px;
        border:1px solid var(--border);background:#fff;color:var(--ink);cursor:pointer;
        text-decoration:none;transition:background .15s,opacity .15s,transform .05s}
      button:hover:not(:disabled),.btn-link:hover{background:#f8fafc}
      button:active:not(:disabled){transform:translateY(1px)}
      button.primary{background:var(--accent);border-color:var(--accent);color:#fff}
      button.primary:hover:not(:disabled){background:var(--accent-2)}
      button:disabled{opacity:.5;cursor:not-allowed}
      .hidden{display:none!important}
      .steps{display:flex;gap:8px;margin-bottom:18px}
      .step{flex:1;display:flex;flex-direction:column;align-items:center;gap:7px;font-size:12px;color:var(--muted)}
      .step .dot{width:28px;height:28px;border-radius:50%;border:2px solid var(--border);
        display:flex;align-items:center;justify-content:center;font-weight:700;background:#fff;transition:all .2s}
      .step.active{color:var(--accent);font-weight:600}
      .step.active .dot{border-color:var(--accent);color:var(--accent);box-shadow:0 0 0 4px rgba(79,70,229,.12)}
      .step.done{color:var(--ink)}
      .step.done .dot{border-color:var(--ok);background:var(--ok);color:#fff}
      .bar{height:12px;background:var(--border);border-radius:99px;overflow:hidden}
      .bar-fill{height:100%;width:0;border-radius:99px;transition:width .6s ease;
        background:linear-gradient(90deg,var(--accent),var(--accent-2));background-size:200% 100%;
        animation:flow 2s linear infinite}
      .bar-fill.err{background:var(--err);animation:none}
      @keyframes flow{0%{background-position:0 0}100%{background-position:-200% 0}}
      .prog-meta{display:flex;justify-content:space-between;gap:12px;margin-top:11px;font-size:13px}
      #phase-label{font-weight:600}
      .prog-actions{margin-top:12px}
      #cancel-run{font-size:12.5px;font-weight:600;padding:7px 13px;border-radius:8px;cursor:pointer;
        color:var(--err);background:#fff;border:1px solid #fecaca}
      #cancel-run:hover:not(:disabled){background:#fef2f2}
      #cancel-run:disabled{opacity:.55;cursor:default}
      .prog-params{font-size:13px;font-weight:600;color:var(--ink);margin:0 0 12px;font-variant-numeric:tabular-nums;word-break:break-word}
      #prog-stats{color:var(--muted);font-variant-numeric:tabular-nums;white-space:nowrap}
      .warn{margin:15px 0 0;padding:10px 12px;border-radius:8px;font-size:13px;
        background:#fffbeb;border:1px solid #fde68a;color:#92400e}
      .warn.err{background:#fef2f2;border-color:#fecaca;color:#991b1b}
      .warn.ok-warn{background:#f0fdf4;border-color:#bbf7d0;color:#166534}
      .log{margin:14px 0 0;background:#0b1220;color:#cbd5e1;border:1px solid #1e293b;border-radius:8px;
        padding:10px 12px;font-family:ui-monospace,SFMono-Regular,Menlo,Consolas,monospace;
        font-size:11.5px;line-height:1.5;max-height:220px;overflow:auto;white-space:pre-wrap;word-break:break-word}
      .log:empty{display:none}
      .log .hd{color:#7dd3fc}
      #status{margin:4px 0;font-size:14px;min-height:20px}
      #status .ok{color:var(--ok);font-weight:600}
      #status .err{color:var(--err);font-weight:600}
      #results{margin-top:14px;display:flex;flex-direction:column;gap:10px}
      .run{border:1px solid var(--border);border-radius:10px;padding:13px 15px;background:#fff}
      .run.latest{border-color:var(--accent);box-shadow:0 0 0 3px rgba(79,70,229,.10)}
      .run-head{display:flex;align-items:center;gap:9px;flex-wrap:wrap;margin-bottom:10px}
      .badge{font-size:11px;font-weight:700;padding:2px 9px;border-radius:99px;background:#eef2ff;color:var(--accent);text-transform:lowercase}
      .badge.latest-b{background:var(--accent);color:#fff}
      .badge.branch-b{background:#f1f5f9;color:#475569;text-transform:none;font-weight:600}
      .badge.antag-b{background:#fef3c7;color:#92400e;text-transform:none;font-weight:600}
      .badge.antag-b.off{background:#f1f5f9;color:#94a3b8}
      .run-id{font-family:ui-monospace,SFMono-Regular,Menlo,Consolas,monospace;font-size:12.5px;color:var(--muted)}
      .run-time{margin-left:auto;font-size:12px;color:#94a3b8;white-space:nowrap}
      .run-metrics{display:grid;grid-template-columns:repeat(auto-fit,minmax(72px,1fr));gap:8px}
      .metric{background:var(--bg);border-radius:7px;padding:7px 9px;text-align:center}
      .metric .mv{font-size:15px;font-weight:700;font-variant-numeric:tabular-nums}
      .metric .ml{font-size:10px;color:var(--muted);text-transform:uppercase;letter-spacing:.04em;margin-top:1px}
      .metric .msub{font-size:9px;color:var(--muted);font-variant-numeric:tabular-nums;margin-top:1px}
      .stattbl{width:100%;border-collapse:collapse;font-size:11px;margin-top:6px;font-variant-numeric:tabular-nums}
      .stattbl th,.stattbl td{text-align:right;padding:2px 7px;border-bottom:1px solid var(--border)}
      .stattbl th{color:var(--muted);font-weight:600}
      .stattbl th:first-child,.stattbl td:first-child{text-align:left;color:var(--muted)}
      .metric.err .mv{color:var(--ok)} .metric.err.bad .mv{color:var(--err)}
      .run-params{margin-top:10px;border-top:1px solid var(--bg);padding-top:8px}
      .run-params summary{font-size:11px;color:var(--muted);cursor:pointer;text-transform:uppercase;letter-spacing:.04em;list-style:none;user-select:none}
      .run-params summary::before{content:"▸ ";font-size:9px}
      .run-params[open] summary::before{content:"▾ "}
      .pgrid{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:4px 16px;margin-top:8px}
      .pkv{display:flex;justify-content:space-between;font-size:12px;border-bottom:1px dotted var(--bg);padding:2px 0}
      .pk{color:var(--muted)} .pv{font-family:ui-monospace,Menlo,Consolas,monospace;font-weight:600}
      .pnote{font-size:10.5px;color:var(--muted);margin-top:6px;font-style:italic}
      #results-loading,#results-empty{color:var(--muted);font-size:13px;padding:8px 2px}
      #results-end{height:1px}
      /* personal car-progress scene (your own scheduled run) */
      .mycar h2{margin:0 0 10px;font-size:12px;font-weight:700;color:var(--muted);text-transform:uppercase;letter-spacing:.05em}
      .race{position:relative;height:56px;border-radius:10px;overflow:hidden;
        background:linear-gradient(#bfe3ff 0%,#bfe3ff 58%,#86d36f 58%,#5bbb4a 100%)}
      .race .road{position:absolute;left:0;right:0;top:58%;bottom:0;background:#7c8a99}
      .race .lane{position:absolute;left:0;right:0;top:76%;height:3px;
        background:repeating-linear-gradient(90deg,#f8fafc 0 14px,transparent 14px 30px)}
      .race .finish{position:absolute;right:8px;top:50%;transform:translateY(-50%);font-size:22px;line-height:1;z-index:1}
      .race .car{position:absolute;left:0;bottom:8px;font-size:26px;line-height:1;
        transition:left 1.2s ease;will-change:left;z-index:2}
      .race.queued .car{animation:idle 1.5s ease-in-out infinite}
      .race.done .car{transition:left .8s ease}
      @keyframes idle{0%,100%{transform:translateY(0)}50%{transform:translateY(-3px)}}
      .mycar-meta{display:flex;justify-content:space-between;gap:10px;margin-top:9px;font-size:13px}
      .mycar-meta .mc-title{font-weight:600}
      .mycar-meta .mc-eta{color:var(--muted);font-variant-numeric:tabular-nums;white-space:nowrap}
      /* scheduled-runs queue list */
      .queue h2{margin:0 0 4px;font-size:15px}
      .queue .qsub{margin:0 0 12px;color:var(--muted);font-size:13px}
      .qrow{display:flex;align-items:center;gap:10px;flex-wrap:wrap;border:1px solid var(--border);
        border-radius:10px;padding:10px 12px;margin-bottom:8px;background:#fff}
      .qrow.prio{border-color:#c7d2fe;background:#f5f7ff}
      .qrow .qpos{font-weight:700;color:var(--muted);font-variant-numeric:tabular-nums;min-width:18px}
      .qrow .qbody{flex:1;min-width:150px;display:flex;flex-direction:column;gap:5px}
      .qrow .qhead{display:flex;align-items:center;gap:7px;flex-wrap:wrap}
      .qrow .qparams{font-size:12.5px;color:var(--muted)}
      .qrow .qeta{font-size:12.5px;color:var(--muted);font-variant-numeric:tabular-nums;white-space:nowrap}
      .badge.prio-b{background:var(--accent);color:#fff;text-transform:none;font-weight:600}
      .badge.mine-b{background:#dcfce7;color:#166534;text-transform:none;font-weight:600}
      .badge.by-b{background:#ede9fe;color:#6d28d9;text-transform:none;font-weight:600}
      .qx{border:1px solid var(--border);background:#fff;color:var(--err);font-size:16px;line-height:1;
        width:30px;height:30px;padding:0;border-radius:8px;cursor:pointer;flex:none}
      .qx:hover:not(:disabled){background:#fef2f2;border-color:#fecaca}
      .qx:disabled{opacity:.5;cursor:not-allowed}
      @media (max-width:560px){
        header{padding:20px 16px 4px}
        main{padding:12px 16px 40px;gap:14px}
        .card{padding:15px}
        h1{font-size:20px}
        .grid{grid-template-columns:repeat(auto-fit,minmax(120px,1fr));gap:10px}
        #run-btn{width:100%}
        .actions .btn-link{flex:1;text-align:center}
        .run{padding:12px}
        .run-metrics{grid-template-columns:repeat(auto-fit,minmax(60px,1fr))}
        .run-time{margin-left:0}
        .prog-meta{flex-wrap:wrap;gap:3px}
        #prog-stats{white-space:normal}
        .log{font-size:11px;max-height:180px}
      }
    </style>
  </head>
  <body>
    <header>
      <h1>Prequal Bench Runner</h1>
      <p class="sub">Run a k3s load-test on the testbed and pull the results.</p>
    </header>
    <main>
      <section class="card">
        <form id="bench-form">
          <div class="grid">
            <div class="field"><label for="policy">Policy</label><input id="policy" value="${DEFAULT_POLICY}" /></div>
            <div class="field"><label for="profile">Profile</label><input id="profile" value="${DEFAULT_PROFILE}" /></div>
            <div class="field"><label for="branch">Branch</label><input id="branch" value="${DEFAULT_BRANCH}" /></div>
            <div class="field"><label for="commitSha">Commit SHA</label><input id="commitSha" placeholder="optional, overrides branch" /></div>
            <div class="field"><label for="reps">Reps</label><input id="reps" type="number" min="1" placeholder="1" /></div>
            <div class="field"><label for="rps">Aggregate RPS</label><input id="rps" type="number" min="1" value="3500" placeholder="3500" /></div>
            <div class="field"><label for="duration">Sec / rep</label><input id="duration" type="number" min="1" placeholder="60" /></div>
            <div class="field"><label for="antagonistSeed">Antagonist seed</label><input id="antagonistSeed" type="number" placeholder="off" /></div>
            <div class="field"><label for="podChaosSeed">Pod chaos seed</label><input id="podChaosSeed" type="number" placeholder="off" /></div>
            <div class="field"><label for="harnessRef">Harness ref</label><input id="harnessRef" placeholder="origin/main (default)" /></div>
            <div class="field"><label for="topology">Topology</label><select id="topology"><option value="reverse-proxy">reverse-proxy</option><option value="sidecar">sidecar</option></select></div>
            <div class="field"><label for="qRif">q_rif override</label><input id="qRif" type="number" step="0.05" min="0" max="1" placeholder="branch default" /></div>
            <div class="field"><label for="probeRate">probe_rate override</label><input id="probeRate" type="number" step="0.5" min="0" placeholder="branch default" /></div>
            <div class="field"><label for="perPodRps">Per-pod RPS</label><input id="perPodRps" type="number" min="1" placeholder="250 (variable-rps)" /></div>
            <div class="field" style="grid-column:1/-1"><label for="loadProfile">Load profile — variable RPS, one "t_sec rps" per line (blank = fixed Aggregate RPS)</label><textarea id="loadProfile" rows="4" style="width:100%;font-family:monospace" placeholder="0 1000&#10;180 3700&#10;360 2000&#10;540 1000"></textarea></div>
          </div>
          <div class="actions">
            <button class="primary" type="submit" id="run-btn">Schedule Benchmark</button>
          </div>
        </form>
      </section>

      <section class="card mycar hidden" id="mycar-card">
        <h2>Your scheduled run</h2>
        <div class="race" id="race">
          <div class="road"></div><div class="lane"></div>
          <span class="finish">🏁</span>
          <span class="car" id="car">🚗</span>
        </div>
        <div class="mycar-meta"><span class="mc-title" id="mc-title"></span><span class="mc-eta" id="mc-eta"></span></div>
      </section>

      <section class="card hidden" id="progress-card">
        <div class="steps">
          <div class="step"><div class="dot">1</div><span>Checkout</span></div>
          <div class="step"><div class="dot">2</div><span>Build</span></div>
          <div class="step"><div class="dot">3</div><span>Run</span></div>
          <div class="step"><div class="dot">4</div><span>Collect</span></div>
        </div>
        <div class="prog-params" id="prog-params"></div>
        <div class="bar"><div class="bar-fill" id="bar-fill"></div></div>
        <div class="prog-meta"><span id="phase-label"></span><span id="prog-stats"></span></div>
        <div class="prog-actions"><button id="cancel-run" class="hidden" type="button">✕ Cancel run</button></div>
        <p class="warn" id="prog-warn"></p>
        <pre class="log" id="prog-log"></pre>
      </section>

      <section class="card queue hidden" id="queue-card">
        <h2>Scheduled runs</h2>
        <p class="qsub">Runs execute one at a time. Pipeline runs jump ahead. Remove a pending run with ✕.</p>
        <div id="queue-list"></div>
      </section>

      <section class="card">
        <div class="actions">
          <button id="show-table">Refresh results</button>
          <button id="download-results">Download all results</button>
          <a class="btn-link" href="/grafana" target="_blank" rel="noopener">Open Grafana</a>
        </div>
        <div id="status"></div>
        <div id="results"></div>
        <div id="results-loading" class="hidden">Loading…</div>
        <div id="results-empty" class="hidden">No results yet — run a benchmark above.</div>
        <div id="results-end"></div>
      </section>
    </main>
    <script>
      (function(){
        function $(id){ return document.getElementById(id); }
        var form=$("bench-form"), runBtn=$("run-btn"), card=$("progress-card");
        var barFill=$("bar-fill"), phaseLabel=$("phase-label"), progStats=$("prog-stats"), progWarn=$("prog-warn"), progLog=$("prog-log"), progParams=$("prog-params"), cancelBtn=$("cancel-run");
        cancelBtn.addEventListener("click", function(){
          if(!confirm("Cancel the running benchmark?")) return;
          cancelBtn.disabled=true; cancelBtn.textContent="Cancelling…";
          fetch("/cancel",{method:"POST"}).then(function(r){return r.json();}).catch(function(){}).then(function(){
            setTimeout(function(){ cancelBtn.disabled=false; cancelBtn.textContent="✕ Cancel run"; tick(); }, 900);
          });
        });
        var statusEl=$("status"), resultsEl=$("results"), resultsEnd=$("results-end"), resultsLoading=$("results-loading"), resultsEmpty=$("results-empty"), showTableBtn=$("show-table"), downloadBtn=$("download-results");
        var myCarCard=$("mycar-card"), raceEl=$("race"), carEl=$("car"), mcTitle=$("mc-title"), mcEta=$("mc-eta");
        var queueCard=$("queue-card"), queueList=$("queue-list");
        var stepEls=Array.prototype.slice.call(document.getElementsByClassName("step"));
        var lastElapsed=0;
        var RUNWARN="⏳ Benchmark in progress — results appear only when the full run completes (no partial data).";

        function esc(s){ return String(s).replace(/[&<>]/g,function(c){return {"&":"&amp;","<":"&lt;",">":"&gt;"}[c];}); }
        function fmt(s){ s=Math.max(0,Math.round(s||0)); var m=Math.floor(s/60); return m? m+"m "+(s%60)+"s" : s+"s"; }
        function idxOf(p){ return {checkout:0,build:1,run:2,collect:3,done:4}[p]; }

        // Runs this browser scheduled — a Set for O(1) membership tests, mirrored to
        // localStorage so a reload still recognises (and animates) your own runs.
        var MYKEY="prequalMyRuns";
        var myIds=(function(){ try{ return new Set(JSON.parse(localStorage.getItem(MYKEY)||"[]")); }catch(e){ return new Set(); } })();
        function saveMine(){ try{ localStorage.setItem(MYKEY, JSON.stringify(Array.from(myIds))); }catch(e){} }
        function addMine(id){ if(id!=null){ myIds.add(id); saveMine(); } }
        function dropMine(id){ if(myIds.delete(id)) saveMine(); }

        function refOf(q){ return (q&&q.commitSha) ? q.commitSha : ((q&&q.branch)||"main"); }
        function paramsLine(q){
          if(!q) return "";
          var bits=[];
          if(q.topology==="sidecar") bits.push("sidecar");
          if(q.rps!=null) bits.push(q.rps+" rps");
          bits.push((q.reps||1)+"×"+(q.duration||60)+"s");
          bits.push(q.antagonistSeed!=null ? ("antagonist seed "+q.antagonistSeed) : "no antagonist");
          if(q.podChaosSeed!=null) bits.push("pod chaos seed "+q.podChaosSeed);
          return bits.join(" · ");
        }

        function steps(phase){
          var idx=idxOf(phase); if(idx===undefined) idx=-1;
          for(var i=0;i<stepEls.length;i++){
            stepEls[i].className="step";
            if(phase==="error") continue;
            if(i<idx) stepEls[i].className="step done";
            else if(i===idx) stepEls[i].className="step active";
          }
        }
        function render(p){
          var pct=(p.percent==null)?0:p.percent;
          barFill.style.width=pct+"%";
          barFill.className = p.phase==="error" ? "bar-fill err" : "bar-fill";
          phaseLabel.textContent = (p.submittedBy? p.submittedBy+" · ":"") + (p.label || p.phase || "");
          if(progParams){
            var pa=p.params||{}, pp=[];
            if(pa.policy) pp.push(pa.policy);
            if(pa.topology==="sidecar") pp.push("sidecar");
            pp.push(pa.commitSha? pa.commitSha.slice(0,8) : (pa.branch||"main"));
            if(pa.rps!=null) pp.push(pa.rps+" rps");
            pp.push((pa.reps||1)+"×"+(pa.duration||60)+"s");
            pp.push(pa.antagonistSeed!=null? ("antagonist seed "+pa.antagonistSeed) : "no antagonist");
            if(pa.podChaosSeed!=null) pp.push("pod chaos seed "+pa.podChaosSeed);
            progParams.textContent=pp.join("  ·  ");
          }
          if(p.elapsedSec!=null) lastElapsed=p.elapsedSec;
          var bits=[];
          if(p.elapsedSec!=null) bits.push("elapsed "+fmt(p.elapsedSec));
          if(p.active && p.etaSec) bits.push("~"+fmt(p.etaSec)+" left");
          bits.push(pct+"%");
          progStats.textContent=bits.join("   ·   ");
          steps(p.phase);
          cancelBtn.classList.toggle("hidden", !p.active);
          if(p.phase==="error"){ progWarn.textContent="✖ "+(p.error||"Benchmark failed"); progWarn.className="warn err"; }
          else if(p.phase==="done"){ progWarn.textContent="✓ Run complete — results below."; progWarn.className="warn ok-warn"; }
          else { progWarn.textContent=RUNWARN; progWarn.className="warn"; }
          if(p.log!=null){
            var stick = progLog.scrollTop + progLog.clientHeight >= progLog.scrollHeight - 24;
            if(progLog.textContent !== p.log){ progLog.textContent = p.log; if(stick) progLog.scrollTop = progLog.scrollHeight; }
          }
        }

        // --- your own scheduled run: a little car creeping toward the finish ---
        function setCar(pct){
          pct=Math.max(0,Math.min(100,pct));
          carEl.style.left="calc("+pct+"% - "+(0.30*pct).toFixed(1)+"px)"; // keep the car within the lane
        }
        var carShownId=null, carDoneTimer=null;
        function renderMyCar(p){
          var liveIds=new Set();
          if(p.running && p.id!=null) liveIds.add(p.id);
          (p.queue||[]).forEach(function(q){ liveIds.add(q.id); });

          // your front-most run: the active one if it's yours, else the first queued of yours
          var mine=null, mode=null;
          if(p.running && myIds.has(p.id)){ mine={id:p.id,params:p.params}; mode="run"; }
          else { var qq=p.queue||[]; for(var i=0;i<qq.length;i++){ if(myIds.has(qq[i].id)){ mine=qq[i]; mode="queue"; break; } } }

          // forget your runs that are neither active nor pending (finished), keeping the
          // one we're about to flash as "arrived".
          var prune=[]; myIds.forEach(function(id){ if(!liveIds.has(id) && !(mine&&id===mine.id)) prune.push(id); });

          if(mine){
            if(carDoneTimer){ clearTimeout(carDoneTimer); carDoneTimer=null; }
            carShownId=mine.id;
            myCarCard.classList.remove("hidden");
            if(mode==="run"){
              raceEl.className="race";
              setCar(p.percent==null?2:Math.max(2,p.percent));
              mcTitle.textContent="Run #"+mine.id+" · "+(p.label||p.phase||"running");
              mcEta.textContent=(p.etaSec? "~"+fmt(p.etaSec)+" left · ":"")+(p.percent==null?0:p.percent)+"%";
            } else {
              raceEl.className="race queued";
              setCar(2);
              mcTitle.textContent="Run #"+mine.id+" · in queue ("+refOf(mine.params)+")";
              mcEta.textContent="starts in ~"+fmt(mine.startInSec);
            }
            prune.forEach(dropMine);
            return;
          }
          if(carShownId!=null && !carDoneTimer){   // your run just finished → drive to the flag
            var doneId=carShownId; carShownId=null;
            raceEl.className="race done"; setCar(100);
            mcTitle.textContent="Run #"+doneId+" · arrived 🏁";
            mcEta.textContent="results below";
            carDoneTimer=setTimeout(function(){ myCarCard.classList.add("hidden"); carDoneTimer=null; }, 9000);
          }
          prune.forEach(dropMine);
        }

        // --- scheduled-runs queue list ---
        function badge(text,cls){ var b=document.createElement("span"); b.className="badge"+(cls?" "+cls:""); b.textContent=text; return b; }
        function removeQueued(id,btn){
          if(btn) btn.disabled=true;
          fetch("/queue/"+id,{method:"DELETE"}).then(function(r){ return r.json(); }).then(function(){
            dropMine(id);
            if(carShownId===id){ carShownId=null; if(carDoneTimer){clearTimeout(carDoneTimer);carDoneTimer=null;} myCarCard.classList.add("hidden"); }
            tick();
          }).catch(function(){ if(btn) btn.disabled=false; });
        }
        function queueRow(q,pos){
          var row=document.createElement("div"); row.className="qrow"+(q.priority?" prio":"");
          var posEl=document.createElement("div"); posEl.className="qpos"; posEl.textContent=pos+"."; row.appendChild(posEl);
          var body=document.createElement("div"); body.className="qbody";
          var head=document.createElement("div"); head.className="qhead";
          head.appendChild(badge(q.params.policy||"run"));
          head.appendChild(badge(refOf(q.params),"branch-b"));
          if(q.submittedBy) head.appendChild(badge(q.submittedBy,"by-b"));
          if(myIds.has(q.id)) head.appendChild(badge("yours","mine-b"));
          body.appendChild(head);
          var pl=document.createElement("div"); pl.className="qparams"; pl.textContent=paramsLine(q.params); body.appendChild(pl);
          row.appendChild(body);
          var eta=document.createElement("div"); eta.className="qeta"; eta.textContent="~"+fmt(q.startInSec)+" to start"; row.appendChild(eta);
          var x=document.createElement("button"); x.className="qx"; x.title="Remove from queue"; x.textContent="✕";
          x.addEventListener("click", function(){ removeQueued(q.id,x); });
          row.appendChild(x);
          return row;
        }
        function renderQueue(q){
          queueList.innerHTML="";
          if(!q || !q.length){ queueCard.classList.add("hidden"); return; }
          queueCard.classList.remove("hidden");
          q.forEach(function(item,i){ queueList.appendChild(queueRow(item,i+1)); });
        }

        // Always-on heartbeat: every open page reflects the shared global state — the
        // running benchmark, the pending queue, and your own car — all from one poll.
        var wasActive=false, hideTimer=null, lastActiveId=null;
        function tick(){
          fetch("/progress").then(function(r){return r.json();}).then(function(p){
            if(!p) return;
            if(p.active){
              if(hideTimer){ clearTimeout(hideTimer); hideTimer=null; }
              card.classList.remove("hidden"); render(p);
              if(lastActiveId!=null && p.id!==lastActiveId) loadResults(true); // a previous run just finished
              lastActiveId=p.id; wasActive=true;
            } else {
              if(wasActive){
                if(p.phase) render(p);            // final done/error frame
                loadResults(true);
                hideTimer=setTimeout(function(){ card.classList.add("hidden"); }, 6000);
              }
              lastActiveId=null; wasActive=false;
            }
            renderQueue(p.queue||[]);
            renderMyCar(p);
          }).catch(function(){});
        }
        function payload(){
          function v(id){ return ($(id).value||"").trim(); }
          function n(id){ var x=$(id).value; return x===""? null : Number(x); }
          return { policy:v("policy"), profile:v("profile"), commitSha:v("commitSha")||null, branch:v("branch"),
            topology:v("topology")||"reverse-proxy",
            reps:n("reps")||null, rps:n("rps")||null, duration:n("duration")||null,
            antagonistSeed: $("antagonistSeed").value===""? null : Number($("antagonistSeed").value),
            podChaosSeed: $("podChaosSeed").value===""? null : Number($("podChaosSeed").value),
            harnessRef: v("harnessRef")||null,
            qRif: n("qRif"), probeRate: n("probeRate"), perPodRps: n("perPodRps"), loadProfile: v("loadProfile")||null };
        }
        var rOffset=0, rTotal=null, rLoading=false, rDone=false, PAGE=12;
        function relTime(iso){
          if(!iso) return "";
          var t=Date.parse(iso); if(isNaN(t)) return "";
          var s=Math.max(0,(Date.now()-t)/1000);
          if(s<60) return Math.floor(s)+"s ago";
          if(s<3600) return Math.floor(s/60)+"m ago";
          if(s<86400) return Math.floor(s/3600)+"h ago";
          return Math.floor(s/86400)+"d ago";
        }
        function ms(v){ return v==null? "–" : (v>=1000? (v/1000).toFixed(2)+"s" : (Math.round(v*10)/10)+"ms"); }
        function metric(label,val,cls,sub){
          var d=document.createElement("div"); d.className="metric"+(cls?" "+cls:"");
          var v=document.createElement("div"); v.className="mv"; v.textContent=val; d.appendChild(v);
          if(sub){ var sv=document.createElement("div"); sv.className="msub"; sv.textContent=sub; d.appendChild(sv); }
          var l=document.createElement("div"); l.className="ml"; l.textContent=label; d.appendChild(l);
          return d;
        }
        function runCard(r,latest){
          var card=document.createElement("div"); card.className="run"+(latest?" latest":"");
          var head=document.createElement("div"); head.className="run-head";
          var b=document.createElement("span"); b.className="badge"+(latest?" latest-b":""); b.textContent=r.policy||"run"; head.appendChild(b);
          if(r.topology==="sidecar"){ var tb=document.createElement("span"); tb.className="badge branch-b"; tb.textContent="sidecar"; head.appendChild(tb); }
          if(r.dynamic){ var db=document.createElement("span"); db.className="badge branch-b"; db.textContent="variable rps"; head.appendChild(db); }
          if(r.branch){ var bb=document.createElement("span"); bb.className="badge branch-b"; bb.textContent=r.branch; head.appendChild(bb); }
          if(r.submittedBy){ var sb=document.createElement("span"); sb.className="badge by-b"; sb.textContent=r.submittedBy; head.appendChild(sb); }
          if(r.antagonist){
            var ap=document.createElement("span"); ap.className="badge antag-b"+(r.antagonist.on?"":" off");
            ap.textContent=r.antagonist.on? ("antagonist · seed "+r.antagonist.seed) : "antagonist · off";
            head.appendChild(ap);
          }
          var id=document.createElement("span"); id.className="run-id"; id.textContent=(r.sha?r.sha+" · ":"")+(r.profile||""); head.appendChild(id);
          var tm=document.createElement("span"); tm.className="run-time"; tm.title=r.isoTime||""; tm.textContent=(latest?"latest · ":"")+relTime(r.isoTime); head.appendChild(tm);
          card.appendChild(head);
          var mw=document.createElement("div"); mw.className="run-metrics";
          if(r.reps){
            var st=r.stats||{};
            function ci(s){ return (s&&s.n>1)? "±"+ms(s.ci95) : null; }
            if(r.dynamic && r.rpsMin!=null) mw.appendChild(metric("rps",r.rpsMin+"–"+r.rpsMax,"var"));
            else if(r.rps!=null) mw.appendChild(metric("rps",String(r.rps)));
            if(r.cpu!=null) mw.appendChild(metric("cpu",Math.round(r.cpu)+"%",null,(st.cpu&&st.cpu.n>1)?"±"+Math.round(st.cpu.ci95)+"%":null));
            mw.appendChild(metric("p50",ms(r.p50),null,ci(st.p50)));
            if(!r.dynamic) mw.appendChild(metric("p95",ms(r.p95),null,ci(st.p95)));
            mw.appendChild(metric("p99",ms(r.p99),null,ci(st.p99)));
            mw.appendChild(metric("p99.9",ms(r.p999),null,ci(st.p999)));
            mw.appendChild(metric("err",r.errPct==null?"–":r.errPct.toFixed(2)+"%","err"+(r.errPct>1?" bad":"")));
            if(r.dynamic && r.sumRifMax!=null) mw.appendChild(metric("max RIF",String(r.sumRifMax)));
            if(r.incompletePct!=null && r.incompletePct>=0.1) mw.appendChild(metric("unfin",r.incompletePct.toFixed(1)+"%"));
            mw.appendChild(metric("reps",String(r.reps)));
          } else {
            var none=document.createElement("div"); none.className="ml"; none.textContent="no summary found"; mw.appendChild(none);
          }
          card.appendChild(mw);
          if(r.reps>1 && r.stats){
            var sdet=document.createElement("details"); sdet.className="run-params";
            var ssum=document.createElement("summary"); ssum.textContent="rep stats (n="+(r.warmupExcluded?((r.reps-1)+" of "+r.reps+", rep0 excluded"):r.reps)+")"; sdet.appendChild(ssum);
            var tbl=document.createElement("table"); tbl.className="stattbl";
            tbl.innerHTML="<thead><tr><th>metric</th><th>mean</th><th>95% CI</th><th>median</th><th>min–max</th><th>CV</th></tr></thead>";
            var tb=document.createElement("tbody");
            [["p50","p50"],["p95","p95"],["p99","p99"],["p99.9","p999"],["cpu","cpu"]].forEach(function(row){
              var s=r.stats[row[1]]; if(!s) return;
              var u=row[1]==="cpu"? function(v){return Math.round(v)+"%";} : ms;
              var tr=document.createElement("tr");
              tr.innerHTML="<td>"+row[0]+"</td><td>"+u(s.mean)+"</td><td>±"+u(s.ci95)+"</td><td>"+u(s.median)+"</td><td>"+u(s.min)+"–"+u(s.max)+"</td><td>"+(s.cv*100).toFixed(1)+"%</td>";
              tb.appendChild(tr);
            });
            tbl.appendChild(tb); sdet.appendChild(tbl); card.appendChild(sdet);
          }
          if(r.dynamic){
            var ga=document.createElement("a"); ga.href="/graphs?run="+encodeURIComponent(r.name); ga.target="_blank";
            ga.textContent="📈 View graphs"; ga.style.cssText="display:inline-block;margin:2px 0 4px;font-size:12px;color:#6ab3ff;text-decoration:none";
            card.appendChild(ga);
          }
          if(r.params){
            var det=document.createElement("details"); det.className="run-params";
            var sum=document.createElement("summary"); sum.textContent="params"; det.appendChild(sum);
            var grid=document.createElement("div"); grid.className="pgrid";
            function kv(k,val){ if(val==null||val==="") return; var d=document.createElement("div"); d.className="pkv";
              var kk=document.createElement("span"); kk.className="pk"; kk.textContent=k;
              var vv=document.createElement("span"); vv.className="pv"; vv.textContent=val;
              d.appendChild(kk); d.appendChild(vv); grid.appendChild(d); }
            var p=r.params, inf=p.lb&&p.lb.inferred?" *":"";
            kv("policy",p.policy); kv("profile",p.profile);
            if(p.commitSha) kv("commit",p.commitSha); else kv("branch",p.branch);
            kv("harness",p.harnessRef); kv("rps",p.rps); kv("reps",p.reps); kv("sec/rep",p.duration);
            kv("antagonist",p.antagonistSeed==null?"off":("seed "+p.antagonistSeed));
            kv("pod chaos",p.podChaosSeed==null?"off":("seed "+p.podChaosSeed)); kv("by",p.submittedBy);
            if(p.lb){ kv("probe_rate",p.lb.probe_rate+inf); kv("pool_size",p.lb.pool_size+inf); kv("max_age_ms",p.lb.max_age_ms+inf);
              kv("q_rif",p.lb.q_rif); kv("b_reuse",p.lb.b_reuse); kv("r_remove",p.lb.r_remove); }
            det.appendChild(grid);
            if(p.lb&&p.lb.inferred){ var note=document.createElement("div"); note.className="pnote"; note.textContent="* LB tuning inferred from branch — not recorded for this run"; det.appendChild(note); }
            card.appendChild(det);
          }
          return card;
        }
        function loadResults(reset){
          if(rLoading) return;
          if(reset){ rOffset=0; rTotal=null; rDone=false; resultsEl.innerHTML=""; resultsEmpty.classList.add("hidden"); }
          if(rDone) return;
          rLoading=true; resultsLoading.classList.remove("hidden");
          fetch("/results.json?offset="+rOffset+"&limit="+PAGE).then(function(r){return r.json();}).then(function(d){
            rTotal=d.total||0;
            (d.runs||[]).forEach(function(r,i){ resultsEl.appendChild(runCard(r, rOffset===0 && i===0)); });
            rOffset += (d.runs||[]).length;
            if(!(d.runs||[]).length || rOffset>=rTotal) rDone=true;
            resultsEmpty.classList.toggle("hidden", rTotal!==0);
            rLoading=false; resultsLoading.classList.add("hidden");
            if(!rDone && sentinelVisible()) loadResults(false); // keep filling short pages
          }).catch(function(){ rLoading=false; resultsLoading.classList.add("hidden"); });
        }
        function sentinelVisible(){ var r=resultsEnd.getBoundingClientRect(); return r.top < (window.innerHeight||document.documentElement.clientHeight)+300; }

        // Schedule a run: enqueue (async=1) and return immediately, so you can keep
        // queueing while others run. The result appears in the list when it finishes.
        form.addEventListener("submit", function(e){
          e.preventDefault();
          statusEl.textContent="";
          runBtn.disabled=true;
          fetch("/bench?async=1",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify(payload())})
          .then(function(resp){ return resp.json().then(function(d){ if(!resp.ok) throw new Error((d&&d.error)||(resp.status+" "+resp.statusText)); return d; }); })
          .then(function(d){
            addMine(d.id);
            statusEl.innerHTML='<span class="ok">✓ Scheduled run #'+d.id+(d.ahead? " · "+d.ahead+" run"+(d.ahead>1?"s":"")+" ahead":" · starting now")+'</span>';
            tick(); setTimeout(tick, 800);
          })
          .catch(function(err){ statusEl.innerHTML='<span class="err">✖ '+esc(err.message)+'</span>'; })
          .then(function(){ runBtn.disabled=false; });
        });

        showTableBtn.addEventListener("click", function(){ loadResults(true); });
        downloadBtn.addEventListener("click", function(){ window.location.href="/results"; });

        // Lazy-load older results as the bottom sentinel scrolls into view.
        if("IntersectionObserver" in window){
          new IntersectionObserver(function(es){ if(es[0].isIntersecting) loadResults(false); }, { rootMargin: "300px" }).observe(resultsEnd);
        } else {
          window.addEventListener("scroll", function(){ if(sentinelVisible()) loadResults(false); });
        }
        loadResults(true);

        // Live shared progress for every open page — poll the global job state forever.
        setInterval(tick, 2500); tick();
      })();
    </script>
  </body>
</html>`);
});

app.post("/bench", async (req, res) => {
  const params = {
    policy: req.body?.policy || DEFAULT_POLICY,
    profile: req.body?.profile || DEFAULT_PROFILE,
    commitSha: req.body?.commitSha || null,
    branch: req.body?.branch || DEFAULT_BRANCH,
    topology: req.body?.topology || DEFAULT_TOPOLOGY,
    reps: req.body?.reps || null,
    rps: req.body?.rps || null,
    duration: req.body?.duration || null,
    antagonistSeed: req.body?.antagonistSeed ?? null,
    podChaosSeed: req.body?.podChaosSeed ?? null,
    harnessRef: req.body?.harnessRef || null, // per-run harness branch; null => HARNESS_REF
    loadProfile: req.body?.loadProfile || null, // variable-rps schedule ("t_sec rps" lines); presence => dynamic run
    perPodRps: req.body?.perPodRps || null,     // rps per Nighthawk replica (dynamic load quantum)
    qRif: req.body?.qRif ?? null,               // per-run override of envoy/prequal.json q_rif
    probeRate: req.body?.probeRate ?? null,     // per-run override of envoy/prequal.json probe_rate
  };

  // async=1 (the web UI) enqueues and returns 202 immediately. The default is a
  // synchronous run that holds the connection and streams the result zip back —
  // the contract the CI pipeline relies on (curl … -o response.zip). Sync
  // (pipeline) runs default to priority so they jump ahead of pending UI runs.
  const flag = (v) => v === "1" || v === "true" || v === true;
  const wantsAsync = flag(req.query.async) || flag(req.body?.async);
  const priority =
    req.query.priority != null ? flag(req.query.priority)
    : req.body?.priority != null ? flag(req.body.priority)
    : !wantsAsync;
  // Who scheduled it (shown in the UI so everyone can see). Defaults by channel.
  const submittedBy = (req.body?.submittedBy ? String(req.body.submittedBy).slice(0, 40) : "") || (priority ? "pipeline" : "web");

  const item = enqueueRun(params, priority, submittedBy);

  if (wantsAsync) {
    const idx = pendingRuns().findIndex((q) => q.id === item.id);
    const activeAhead = job && job.phase !== "done" && job.phase !== "error" && job.id !== item.id ? 1 : 0;
    res.status(202).json({ id: item.id, queued: true, priority, ahead: (idx < 0 ? 0 : idx) + activeAhead });
    return;
  }

  try {
    const resultPath = await item.done; // resolves when the worker finishes this run
    streamPathAsZip(res, resultPath);
  } catch (error) {
    logWithTimestamp("Synchronous /bench run failed", error);
    res.status(500).json({ error: error.message, stderr: error.stderr });
  }
});

// Remove a still-pending run. The run currently executing is not in the queue and
// cannot be removed this way.
app.delete("/queue/:id", (req, res) => {
  const id = Number(req.params.id);
  for (const lane of [priorityQueue, normalQueue]) {
    const i = lane.findIndex((q) => q.id === id);
    if (i >= 0) {
      const [removed] = lane.splice(i, 1);
      removed.reject(new Error("Removed from the queue before it ran."));
      logWithTimestamp(`Removed queued run #${id} (${removed.params.policy})`);
      return res.json({ removed: id });
    }
  }
  return res.status(404).json({ error: "Not in queue (already running or finished)." });
});

// Cancel the run that is currently executing. Kills the local in-flight subprocess
// so the worker unblocks immediately (any phase: checkout/build/run/collect), then
// SIGINTs the remote run_k8s so its port-forward and StressChaos tear down cleanly
// (a hard kill of the local ssh would orphan them), and clears the leftover
// Nighthawk Job. Returns {cancelled:false} if nothing is running.
async function cancelActiveRun() {
  if (!job || job.phase === "done" || job.phase === "error") return false;
  cancelRequested = true;
  logLine("── cancel requested by user ──");
  if (currentChild) { try { currentChild.kill("SIGKILL"); } catch {} }
  await new Promise((resolve) => {
    const c = spawn("ssh", [...SSH_OPTS, BENCH_HOST,
      'pkill -INT -f "run_k8s[.]py run"; sleep 3; ' +
      // run_k8s can die via SIGHUP (local ssh kill) before the INT lands, skipping its
      // finally blocks — reap the chaos children explicitly (SIGTERM runs their own
      // CR cleanup) and clear their CRs as backstop, or they keep stressing/killing
      // pods into the NEXT run for up to their --duration.
      'pkill -TERM -f "chaos/antagonist[.]py"; pkill -TERM -f "chaos/reaper[.]py"; pkill -TERM -f "chaos/loadgen[.]py"; ' +
      'kubectl -n prequal delete stresschaos -l antagonist=1 --ignore-not-found --wait=false >/dev/null 2>&1; ' +
      'kubectl -n prequal delete podchaos -l reaper=1 --ignore-not-found --wait=false >/dev/null 2>&1; ' +
      'kubectl -n prequal delete job nighthawk --ignore-not-found >/dev/null 2>&1; ' +
      'kubectl -n prequal delete deploy nighthawk-gen --ignore-not-found >/dev/null 2>&1; ' +
      'fuser -k 9901/tcp >/dev/null 2>&1; true']);
    c.on("close", resolve); c.on("error", resolve);
  });
  return true;
}

app.post("/cancel", async (req, res) => {
  try {
    res.json({ cancelled: await cancelActiveRun() });
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});

const server = USE_HTTPS
  ? https.createServer(
    {
      key: fs.readFileSync(CERT_KEY_PATH),
      cert: fs.readFileSync(CERT_PATH),
    },
    app
  )
  : app;

server.listen(PORT, () => {
  const protocol = USE_HTTPS ? "https" : "http";
  logWithTimestamp(`Bench runner listening on ${protocol}://localhost:${PORT}`);
});
