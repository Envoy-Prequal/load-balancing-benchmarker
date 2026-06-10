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
const HARNESS_REF = process.env.HARNESS_REF || "origin/main";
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

function startJob(params) {
  job = { phase: "checkout", params, startedAt: Date.now(), endedAt: null, error: null, log: [] };
}
function jobPhase(phase) {
  if (job) job.phase = phase;
}
function finishJob(phase, error) {
  if (job) { job.phase = phase; job.endedAt = Date.now(); job.error = error || null; }
}
function estimateTotalSec({ reps, duration } = {}) {
  const r = Number(reps) || 1;
  const d = Number(duration) || 60;
  // checkout+build, then per-rep (nighthawk + fresh-fleet reset), then collect.
  return 150 + r * (d + 180) + 45;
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
function execFileAsync(command, args, options = {}) {
  return new Promise((resolve, reject) => {
    const child = spawn(command, args, options);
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
    child.on("error", (err) => { err.stdout = stdout; err.stderr = stderr; reject(err); });
    child.on("close", (code) => {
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

// Refresh the harness clone to HARNESS_REF (clones it on first use).
async function ensureHarnessRepo() {
  if (!fs.existsSync(path.join(HARNESS_REPO_DIR, ".git"))) {
    await execFileAsync("git", ["clone", HARNESS_REPO, HARNESS_REPO_DIR]);
  }
  await execFileAsync(
    "git",
    ["fetch", "origin", "--prune", "+refs/heads/*:refs/remotes/origin/*"],
    { cwd: HARNESS_REPO_DIR }
  );
  await execFileAsync("git", ["reset", "--hard"], { cwd: HARNESS_REPO_DIR });
  await execFileAsync("git", ["checkout", "--detach", HARNESS_REF], { cwd: HARNESS_REPO_DIR });
}

async function gitCheckout(commitSha, branch = DEFAULT_BRANCH) {
  await ensureRepo();
  await ensureHarnessRepo();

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

async function runBenchmark({ policy, profile, commitSha, branch, reps, rps, duration, antagonistSeed }) {
  logWithTimestamp(`Running benchmark with policy=${policy}, profile=${profile}, commitSha=${commitSha}, branch=${branch}`);
  logWithTimestamp("Checking out commit...");
  logLine(`── checkout & assemble tree (${commitSha || branch}) ──`);
  await gitCheckout(commitSha, branch);

  const sha = await getCurrentCommitSha();

  // Sync the checked-out tree to a dedicated remote tree, build sha-tagged images
  // into the testbed registry, then bench them. Cargo.lock is excluded from
  // --delete because it is gitignored upstream but required by the image build.
  logWithTimestamp(`Syncing tree to ${BENCH_HOST}:${REMOTE_REPO}...`);
  logLine(`── sync tree to ${BENCH_HOST}:${REMOTE_REPO} ──`);
  await execFileAsync("rsync", [
    "-a", "--delete", "--exclude", ".git", "--exclude", "Cargo.lock",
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
      ...(reps ? ["--reps", String(reps)] : []),
      ...(rps ? ["--rps", String(rps)] : []),
      ...(duration ? ["--duration", String(duration)] : []),
      ...(antagonistSeed != null ? ["--antagonist-seed", String(antagonistSeed)] : []),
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

const RESULT_MARKERS = ["rep(s) in ", "results in ", "Errored, find error log in "];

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

// Aggregate a run's per-rep summary.json files into mean latency + error rate.
function aggregateRun(dir) {
  let files;
  try {
    const reps = fs.readdirSync(dir, { withFileTypes: true })
      .filter((e) => e.isDirectory() && /^rep/.test(e.name))
      .map((e) => path.join(dir, e.name, "summary.json"));
    files = reps.length ? reps : [path.join(dir, "summary.json")];
  } catch {
    return null;
  }
  const acc = { p50: [], p95: [], p99: [], p999: [] };
  let totReq = 0, totOk = 0, n = 0;
  for (const f of files) {
    let s;
    try { s = JSON.parse(fs.readFileSync(f, "utf-8")); } catch { continue; }
    const lat = s.statistics?.["benchmark_http_client.latency_2xx"]?.percentiles_ms;
    if (lat) for (const p of Object.keys(acc)) if (lat[p] != null) acc[p].push(lat[p]);
    const c = s.counters || {};
    totReq += c["upstream_rq_total"] || 0;
    totOk += c["benchmark.http_2xx"] || 0;
    n++;
  }
  if (!n) return null;
  const mean = (a) => (a.length ? a.reduce((x, y) => x + y, 0) / a.length : null);
  return {
    reps: n,
    p50: mean(acc.p50), p95: mean(acc.p95), p99: mean(acc.p99), p999: mean(acc.p999),
    errPct: totReq ? (100 * (totReq - totOk)) / totReq : null,
    totalReq: totReq,
  };
}

// Aggregate RPS for a run: prefer the recorded meta value, else derive it from a
// nighthawk.json (requests_per_second x concurrency) so older runs still show it.
function runRps(dir, metaRps) {
  if (metaRps != null) return metaRps;
  let files;
  try {
    const reps = fs.readdirSync(dir, { withFileTypes: true })
      .filter((e) => e.isDirectory() && /^rep/.test(e.name))
      .map((e) => path.join(dir, e.name, "nighthawk.json"));
    files = reps.length ? reps : [path.join(dir, "nighthawk.json")];
  } catch {
    return null;
  }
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
      return {
        name, ...parseRunDir(name), ...(aggregateRun(dir) || { reps: 0 }),
        branch: (meta && meta.branch) || null,
        rps: runRps(dir, meta && meta.rps),
        // null = unknown (pre-meta run); else {on, seed} from the recorded params
        antagonist: meta ? { on: meta.antagonistSeed != null, seed: meta.antagonistSeed ?? null } : null,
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
  if (!job) return res.json({ active: false });
  const elapsedSec = Math.round((Date.now() - job.startedAt) / 1000);
  const terminal = job.phase === "done" || job.phase === "error";
  const totalSec = estimateTotalSec(job.params);
  const percent =
    job.phase === "done" ? 100 : Math.min(99, Math.round((elapsedSec / totalSec) * 100));
  res.json({
    active: !terminal,
    phase: job.phase,
    label: PHASE_LABELS[job.phase] || job.phase,
    percent,
    elapsedSec,
    etaSec: terminal ? 0 : Math.max(0, totalSec - elapsedSec),
    params: job.params,
    error: job.error,
    log: (job.log || []).join("\n"),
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
      form.disabled{opacity:.55;pointer-events:none}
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
      .metric.err .mv{color:var(--ok)} .metric.err.bad .mv{color:var(--err)}
      #results-loading,#results-empty{color:var(--muted);font-size:13px;padding:8px 2px}
      #results-end{height:1px}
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
            <div class="field"><label for="rps">Aggregate RPS</label><input id="rps" type="number" min="1" placeholder="4000" /></div>
            <div class="field"><label for="duration">Sec / rep</label><input id="duration" type="number" min="1" placeholder="60" /></div>
            <div class="field"><label for="antagonistSeed">Antagonist seed</label><input id="antagonistSeed" type="number" placeholder="off" /></div>
          </div>
          <div class="actions">
            <button class="primary" type="submit" id="run-btn">Run Benchmark</button>
          </div>
        </form>
      </section>

      <section class="card hidden" id="progress-card">
        <div class="steps">
          <div class="step"><div class="dot">1</div><span>Checkout</span></div>
          <div class="step"><div class="dot">2</div><span>Build</span></div>
          <div class="step"><div class="dot">3</div><span>Run</span></div>
          <div class="step"><div class="dot">4</div><span>Collect</span></div>
        </div>
        <div class="bar"><div class="bar-fill" id="bar-fill"></div></div>
        <div class="prog-meta"><span id="phase-label"></span><span id="prog-stats"></span></div>
        <p class="warn" id="prog-warn"></p>
        <pre class="log" id="prog-log"></pre>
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
        var barFill=$("bar-fill"), phaseLabel=$("phase-label"), progStats=$("prog-stats"), progWarn=$("prog-warn"), progLog=$("prog-log");
        var statusEl=$("status"), resultsEl=$("results"), resultsEnd=$("results-end"), resultsLoading=$("results-loading"), resultsEmpty=$("results-empty"), showTableBtn=$("show-table"), downloadBtn=$("download-results");
        var stepEls=Array.prototype.slice.call(document.getElementsByClassName("step"));
        var poll=null, running=false, weStarted=false, lastElapsed=0;
        var RUNWARN="⏳ Benchmark in progress — results appear only when the full run completes (no partial data).";

        function esc(s){ return String(s).replace(/[&<>]/g,function(c){return {"&":"&amp;","<":"&lt;",">":"&gt;"}[c];}); }
        function fmt(s){ s=Math.max(0,Math.round(s||0)); var m=Math.floor(s/60); return m? m+"m "+(s%60)+"s" : s+"s"; }
        function idxOf(p){ return {checkout:0,build:1,run:2,collect:3,done:4}[p]; }

        function setBusy(on){
          running=on;
          runBtn.disabled=on; downloadBtn.disabled=on;
          form.classList.toggle("disabled", on);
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
          phaseLabel.textContent = p.label || p.phase || "";
          if(p.elapsedSec!=null) lastElapsed=p.elapsedSec;
          var bits=[];
          if(p.elapsedSec!=null) bits.push("elapsed "+fmt(p.elapsedSec));
          if(p.active && p.etaSec) bits.push("~"+fmt(p.etaSec)+" left");
          bits.push(pct+"%");
          progStats.textContent=bits.join("   ·   ");
          steps(p.phase);
          if(p.phase==="error"){ progWarn.textContent="✖ "+(p.error||"Benchmark failed"); progWarn.className="warn err"; }
          else if(p.phase==="done"){ progWarn.textContent="✓ Run complete — results downloaded; table refreshed below."; progWarn.className="warn ok-warn"; }
          else { progWarn.textContent=RUNWARN; progWarn.className="warn"; }
          if(p.log!=null){
            var stick = progLog.scrollTop + progLog.clientHeight >= progLog.scrollHeight - 24;
            if(progLog.textContent !== p.log){ progLog.textContent = p.log; if(stick) progLog.scrollTop = progLog.scrollHeight; }
          }
        }
        function stopPoll(){ if(poll){ clearInterval(poll); poll=null; } }
        function startPoll(){
          stopPoll();
          poll=setInterval(function(){
            fetch("/progress").then(function(r){return r.json();}).then(function(p){
              if(!p || (p.active===false && !p.phase)) return;
              render(p);
              if(p.active===false && !weStarted){
                stopPoll(); setBusy(false);
                if(p.phase==="done"){ statusEl.innerHTML='<span class="ok">✓ Run finished.</span>'; loadResults(true); }
                else { statusEl.innerHTML='<span class="err">✖ '+esc(p.error||"Run failed")+'</span>'; }
              }
            }).catch(function(){});
          },2000);
        }
        function payload(){
          function v(id){ return ($(id).value||"").trim(); }
          function n(id){ var x=$(id).value; return x===""? null : Number(x); }
          return { policy:v("policy"), profile:v("profile"), commitSha:v("commitSha")||null, branch:v("branch"),
            reps:n("reps")||null, rps:n("rps")||null, duration:n("duration")||null,
            antagonistSeed: $("antagonistSeed").value===""? null : Number($("antagonistSeed").value) };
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
        function metric(label,val,cls){
          var d=document.createElement("div"); d.className="metric"+(cls?" "+cls:"");
          var v=document.createElement("div"); v.className="mv"; v.textContent=val; d.appendChild(v);
          var l=document.createElement("div"); l.className="ml"; l.textContent=label; d.appendChild(l);
          return d;
        }
        function runCard(r,latest){
          var card=document.createElement("div"); card.className="run"+(latest?" latest":"");
          var head=document.createElement("div"); head.className="run-head";
          var b=document.createElement("span"); b.className="badge"+(latest?" latest-b":""); b.textContent=r.policy||"run"; head.appendChild(b);
          if(r.branch){ var bb=document.createElement("span"); bb.className="badge branch-b"; bb.textContent=r.branch; head.appendChild(bb); }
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
            if(r.rps!=null) mw.appendChild(metric("rps",String(r.rps)));
            mw.appendChild(metric("p50",ms(r.p50)));
            mw.appendChild(metric("p95",ms(r.p95)));
            mw.appendChild(metric("p99",ms(r.p99)));
            mw.appendChild(metric("p99.9",ms(r.p999)));
            mw.appendChild(metric("err",r.errPct==null?"–":r.errPct.toFixed(2)+"%","err"+(r.errPct>1?" bad":"")));
            mw.appendChild(metric("reps",String(r.reps)));
          } else {
            var none=document.createElement("div"); none.className="ml"; none.textContent="no summary found"; mw.appendChild(none);
          }
          card.appendChild(mw);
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

        form.addEventListener("submit", function(e){
          e.preventDefault();
          if(running) return;
          weStarted=true; statusEl.textContent=""; progLog.textContent="";
          card.classList.remove("hidden");
          render({phase:"checkout", label:"Starting…", percent:1, active:true, elapsedSec:0});
          setBusy(true); startPoll();
          fetch("/bench",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify(payload())})
          .then(function(resp){
            if(!resp.ok){ return resp.text().then(function(t){ throw new Error(resp.status+" "+resp.statusText+(t?" — "+t:"")); }); }
            return resp.blob().then(function(blob){
              var disp=resp.headers.get("content-disposition")||"results.zip";
              var m=disp.match(/filename="?([^";]+)"?/);
              var a=document.createElement("a"); a.href=URL.createObjectURL(blob); a.download=m? m[1] : "results.zip";
              document.body.appendChild(a); a.click(); a.remove(); URL.revokeObjectURL(a.href);
            });
          })
          .then(function(){
            stopPoll(); render({phase:"done", label:"Complete", percent:100, active:false, elapsedSec:lastElapsed});
            setBusy(false); statusEl.innerHTML='<span class="ok">✓ Benchmark complete — results downloaded.</span>'; loadResults(true);
          })
          .catch(function(err){
            stopPoll(); render({phase:"error", label:"Failed", percent:100, active:false, error:err.message, elapsedSec:lastElapsed});
            setBusy(false); statusEl.innerHTML='<span class="err">✖ '+esc(err.message)+'</span>';
          })
          .then(function(){ weStarted=false; });
        });

        showTableBtn.addEventListener("click", function(){ loadResults(true); });
        downloadBtn.addEventListener("click", function(){ if(!running) window.location.href="/results"; });

        // Lazy-load older results as the bottom sentinel scrolls into view.
        if("IntersectionObserver" in window){
          new IntersectionObserver(function(es){ if(es[0].isIntersecting) loadResults(false); }, { rootMargin: "300px" }).observe(resultsEnd);
        } else {
          window.addEventListener("scroll", function(){ if(sentinelVisible()) loadResults(false); });
        }
        loadResults(true);

        // Attach to a run already in progress (e.g. started elsewhere, or after a refresh).
        fetch("/progress").then(function(r){return r.json();}).then(function(p){
          if(p && p.active){ weStarted=false; card.classList.remove("hidden"); setBusy(true); render(p); startPoll(); }
        }).catch(function(){});
      })();
    </script>
  </body>
</html>`);
});

app.post(
  "/bench",
  wrapQueued(async (req, res) => {
    const policy = req.body?.policy || DEFAULT_POLICY;
    const profile = req.body?.profile || DEFAULT_PROFILE;
    const commitSha = req.body?.commitSha || null;
    const branch = req.body?.branch || DEFAULT_BRANCH;
    const reps = req.body?.reps || null;
    const rps = req.body?.rps || null;
    const duration = req.body?.duration || null;
    const antagonistSeed = req.body?.antagonistSeed ?? null;

    const params = { policy, profile, commitSha, branch, reps, rps, duration, antagonistSeed };
    startJob(params);
    try {
      const benchmarkOutput = await runBenchmark(params);

      jobPhase("collect");
      logLine("── collect results ──");
      const remotePath = await getLatestResultPath(benchmarkOutput);
      if (!remotePath) {
        finishJob("error", "No benchmark results found");
        res.status(404).json({ error: "No benchmark results found" });
        return;
      }

      let latestPath = await pullRemoteResults(remotePath);

      if (policy === "prequal") {
        logWithTimestamp("Renaming prequal results to include commit sha...");
        latestPath = await renamePrequalResults(latestPath);
      }

      finishJob("done");
      // Persist run params so the results UI can show branch (and rps/reps/etc.).
      // branch is only meaningful when the run was branch-driven (no explicit sha).
      try {
        fs.writeFileSync(
          path.join(latestPath, "meta.json"),
          JSON.stringify({ policy, profile, commitSha, branch: commitSha ? null : branch, rps, reps, duration, antagonistSeed })
        );
      } catch (e) {
        logWithTimestamp("Failed to write meta.json", e.message);
      }
      streamPathAsZip(res, latestPath);
    } catch (error) {
      finishJob("error", error.message);
      throw error;
    }
  })
);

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
