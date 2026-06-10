const path = require("path");
const fs = require("fs");
const https = require("https");
const express = require("express");
const archiver = require("archiver");
const { execFile } = require("child_process");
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

function execFileAsync(command, args, options) {
  return new Promise((resolve, reject) => {
    execFile(command, args, options, (error, stdout, stderr) => {
      if (error) {
        error.stdout = stdout;
        error.stderr = stderr;
        reject(error);
        return;
      }
      resolve({ stdout, stderr });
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
  await gitCheckout(commitSha, branch);

  const sha = await getCurrentCommitSha();

  // Sync the checked-out tree to a dedicated remote tree, build sha-tagged images
  // into the testbed registry, then bench them. Cargo.lock is excluded from
  // --delete because it is gitignored upstream but required by the image build.
  logWithTimestamp(`Syncing tree to ${BENCH_HOST}:${REMOTE_REPO}...`);
  await execFileAsync("rsync", [
    "-a", "--delete", "--exclude", ".git", "--exclude", "Cargo.lock",
    "-e", `ssh ${SSH_OPTS.join(" ")}`,
    `${REPO_DIR}/`, `${BENCH_HOST}:${REMOTE_REPO}/`,
  ]);

  logWithTimestamp(`Building images :${sha} on ${BENCH_HOST}...`);
  await runRemote("build", "--tag", sha, "--push");

  logWithTimestamp(`Running benchmark on ${BENCH_HOST}...`);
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

app.get("/", (req, res) => {
  res
    .status(200)
    .type("html")
    .send(`<!doctype html>
<html lang="en">
  <head>
    <meta charset="utf-8" />
    <meta name="viewport" content="width=device-width, initial-scale=1" />
    <title>Bench Runner</title>
    <style>
      :root {
        color-scheme: light;
      }
      body {
        font-family: Arial, sans-serif;
        margin: 24px;
        max-width: 720px;
      }
      h1 {
        font-size: 20px;
        margin-bottom: 12px;
      }
      .field {
        margin: 12px 0;
      }
      label {
        display: block;
        font-weight: 600;
        margin-bottom: 6px;
      }
      input {
        width: 100%;
        padding: 8px 10px;
        font-size: 14px;
      }
      .row {
        display: flex;
        gap: 12px;
      }
      .row .field {
        flex: 1;
      }
      button {
        padding: 10px 14px;
        font-size: 14px;
        cursor: pointer;
      }
      #status {
        margin-top: 12px;
        font-size: 13px;
      }
    </style>
  </head>
  <body>
    <h1>Bench Runner</h1>
    <form id="bench-form">
      <div class="row">
        <div class="field">
          <label for="policy">Policy</label>
          <input id="policy" name="policy" value="${DEFAULT_POLICY}" />
        </div>
        <div class="field">
          <label for="profile">Profile</label>
          <input id="profile" name="profile" value="${DEFAULT_PROFILE}" />
        </div>
      </div>
      <div class="field">
        <label for="commitSha">Commit SHA (optional)</label>
        <input id="commitSha" name="commitSha" placeholder="e.g. c736cae1ef4e98df..." />
      </div>
      <div class="row">
        <div class="field">
          <label for="reps">Reps</label>
          <input id="reps" name="reps" type="number" placeholder="1" />
        </div>
        <div class="field">
          <label for="rps">Aggregate RPS</label>
          <input id="rps" name="rps" type="number" placeholder="4000" />
        </div>
        <div class="field">
          <label for="duration">Seconds per rep</label>
          <input id="duration" name="duration" type="number" placeholder="60" />
        </div>
        <div class="field">
          <label for="antagonistSeed">Antagonist seed (blank = off)</label>
          <input id="antagonistSeed" name="antagonistSeed" type="number" placeholder="" />
        </div>
      </div>
      <div class="field">
        <label for="branch">Branch (used when commit SHA is empty)</label>
        <input id="branch" name="branch" value="${DEFAULT_BRANCH}" />
      </div>
      <div class="row">
        <button type="submit">Run Benchmark</button>
        <button type="button" id="download-results">Download All Results</button>
        <button type="button" id="show-table">Show Results Table</button>
      </div>
    </form>
    <div id="status"></div>
    <pre id="table-output"></pre>
    <script>
      const form = document.getElementById("bench-form");
      const downloadResults = document.getElementById("download-results");
      const showTable = document.getElementById("show-table");
      const status = document.getElementById("status");
      const tableOutput = document.getElementById("table-output");

      function setStatus(message) {
        status.textContent = message;
      }

      function setTable(text) {
        tableOutput.textContent = text;
      }

      form.addEventListener("submit", async (event) => {
        event.preventDefault();
        setStatus("Starting benchmark...");

        const payload = {
          policy: document.getElementById("policy").value.trim(),
          profile: document.getElementById("profile").value.trim(),
          commitSha: document.getElementById("commitSha").value.trim() || null,
          branch: document.getElementById("branch").value.trim(),
          reps: Number(document.getElementById("reps").value) || null,
          rps: Number(document.getElementById("rps").value) || null,
          duration: Number(document.getElementById("duration").value) || null,
          antagonistSeed: document.getElementById("antagonistSeed").value === "" ? null : Number(document.getElementById("antagonistSeed").value),
        };

        try {
          const response = await fetch("/bench", {
            method: "POST",
            headers: {
              "Content-Type": "application/json",
            },
            body: JSON.stringify(payload),
          });

          if (!response.ok) {
            const errorBody = await response.text();
            setStatus(\`Request failed: \${response.status} \${response.statusText}. \${errorBody}\`);
            return;
          }

          const blob = await response.blob();
          const url = URL.createObjectURL(blob);
          const link = document.createElement("a");
          const disposition = response.headers.get("content-disposition") || "results.zip";
          const match = disposition.match(/filename=\"?([^\";]+)\"?/);
          link.href = url;
          link.download = match ? match[1] : "results.zip";
          document.body.appendChild(link);
          link.click();
          link.remove();
          URL.revokeObjectURL(url);
          setStatus("Benchmark complete. Download started.");
        } catch (error) {
          setStatus(\`Request failed: \${error.message}\`);
        }
      });

      downloadResults.addEventListener("click", () => {
        window.location.href = "/results";
      });

      showTable.addEventListener("click", async () => {
        setStatus("Loading table...");
        setTable("");

        try {
          const response = await fetch("/table");
          if (!response.ok) {
            const errorBody = await response.text();
            setStatus(\`Request failed: \${response.status} \${response.statusText}. \${errorBody}\`);
            return;
          }

          const text = await response.text();
          setTable(text || "(no results)");
          setStatus("Table loaded.");
        } catch (error) {
          setStatus(\`Request failed: \${error.message}\`);
        }
      });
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

    const benchmarkOutput = await runBenchmark({ policy, profile, commitSha, branch, reps, rps, duration, antagonistSeed });

    const remotePath = await getLatestResultPath(benchmarkOutput);
    if (!remotePath) {
      res.status(404).json({ error: "No benchmark results found" });
      return;
    }

    let latestPath = await pullRemoteResults(remotePath);

    if (policy === "prequal") {
      logWithTimestamp("Renaming prequal results to include commit sha...");
      latestPath = await renamePrequalResults(latestPath);
    }

    streamPathAsZip(res, latestPath);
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
