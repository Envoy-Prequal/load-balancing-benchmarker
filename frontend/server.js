const path = require("path");
const fs = require("fs");
const fsp = fs.promises;
const https = require("https");
const express = require("express");
const archiver = require("archiver");
const { execFile } = require("child_process");

const app = express();
app.use(express.json());

const PORT = Number(process.env.PORT || 8443);
const USE_HTTPS = (process.env.HTTPS || "true").toLowerCase() !== "false";
const CERT_KEY_PATH = process.env.CERT_KEY_PATH || path.join(process.cwd(), "certs", "privkey.pem");
const CERT_PATH = process.env.CERT_PATH || path.join(process.cwd(), "certs", "fullchain.pem");
const DEFAULT_PROFILE = "realistic";
const DEFAULT_POLICY = "prequal";
const REPO_DIR = path.join(process.cwd(), "19b");
const BENCH_DIR = path.join(REPO_DIR, "bench");
const RESULTS_DIR = path.join(BENCH_DIR, "results");

function logWithTimestamp(...args) {
  console.log(new Date().toISOString(), ...args);
}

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

const queue = new RequestQueue();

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

  await execFileAsync("git", ["fetch", "--tags", "origin"], { cwd: REPO_DIR });
}

async function checkoutCommit(commitTag, profile) {
  if (profile !== DEFAULT_PROFILE) {
    return;
  }

  if (commitTag) {
    await execFileAsync("git", ["checkout", commitTag], { cwd: REPO_DIR });
    return;
  }

  await execFileAsync("git", ["checkout", "main"], { cwd: REPO_DIR });
  await execFileAsync("git", ["pull", "origin", "main"], { cwd: REPO_DIR });
}

async function runBenchmark({ policy, profile, commitTag }) {
  logWithTimestamp(`Running benchmark with policy=${policy}, profile=${profile}, commitTag=${commitTag}`);
  logWithTimestamp("Ensuring repo is ready...");
  await ensureRepo();
  logWithTimestamp("Checking out commit...");
  await checkoutCommit(commitTag, profile);

  if (!fs.existsSync(BENCH_DIR)) {
    throw new Error(`Bench directory not found at ${BENCH_DIR}`);
  }

  const args = ["bench/run.py", "--policy", policy, "--profile", profile];
  logWithTimestamp(`Executing benchmark script in ${REPO_DIR}: python ${args.join(" ")}`);
  try {
    await execFileAsync("python", args, { cwd: REPO_DIR });
  } catch (error) {
    logWithTimestamp("Benchmark script failed; continuing to stream latest results.");
    if (error.stderr) {
      logWithTimestamp(error.stderr.trim());
    }
  }
}

async function resolveCommitHash(commitTag) {
  const rev = commitTag ? commitTag : "HEAD";
  const { stdout } = await execFileAsync("git", ["rev-parse", "--short=8", rev], { cwd: REPO_DIR });
  return stdout.trim();
}

async function renamePrequalResults(latestPath, commitHash) {
  const stat = fs.statSync(latestPath);
  if (!stat.isDirectory()) {
    return latestPath;
  }

  const parentDir = path.dirname(latestPath);
  const currentName = path.basename(latestPath);
  const baseName = `prequal-${commitHash}-${currentName.substring(8)}`;
  let targetPath = path.join(parentDir, baseName);

  if (targetPath === latestPath) {
    return latestPath;
  }

  if (fs.existsSync(targetPath)) {
    const suffix = new Date().toISOString().replace(/[:.]/g, "");
    targetPath = path.join(parentDir, `${baseName}-${suffix}`);
  }

  await fsp.rename(latestPath, targetPath);
  logWithTimestamp(`Renamed results folder to ${path.basename(targetPath)}`);
  return targetPath;
}

async function getLatestResultPath() {
  if (!fs.existsSync(RESULTS_DIR)) {
    return null;
  }

  const entries = await fsp.readdir(RESULTS_DIR, { withFileTypes: true });
  if (entries.length === 0) {
    return null;
  }

  const stats = await Promise.all(
    entries.map(async (entry) => {
      const entryPath = path.join(RESULTS_DIR, entry.name);
      const stat = await fsp.stat(entryPath);
      return { entry, entryPath, mtimeMs: stat.mtimeMs };
    })
  );

  stats.sort((a, b) => b.mtimeMs - a.mtimeMs);
  return stats[0].entryPath;
}

function streamZipFromPath(res, zipName, targetPath) {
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

function streamZipOfResults(res) {
  logWithTimestamp("Streaming zip of all results");
  if (!fs.existsSync(RESULTS_DIR)) {
    res.status(404).json({ error: "bench/results not found" });
    return;
  }

  res.setHeader("Content-Type", "application/zip");
  res.setHeader("Content-Disposition", "attachment; filename=\"bench-results.zip\"");

  const archive = archiver("zip", { zlib: { level: 9 } });
  archive.on("error", (err) => {
    res.status(500).json({ error: err.message });
  });

  archive.pipe(res);
  archive.directory(RESULTS_DIR, "results");
  archive.finalize();
}

function wrapQueued(handler) {
  return (req, res) => {
    queue.enqueue(async () => {
      try {
        await handler(req, res);
      } catch (error) {
        res.status(500).json({ error: error.message, stderr: error.stderr });
      }
    });
  };
}

app.get(
  "/results",
  wrapQueued(async (req, res) => {
    streamZipOfResults(res);
  })
);

app.get("/ping", (req, res) => {
  logWithTimestamp("Received ping");
  res.json({ ok: true });
});

app.post(
  "/bench",
  wrapQueued(async (req, res) => {
    const policy = req.body?.policy || DEFAULT_POLICY;
    const profile = req.body?.profile || DEFAULT_PROFILE;
    const commitTag = req.body?.commitTag || null;

    if (profile !== DEFAULT_PROFILE && commitTag) {
      res.status(400).json({ error: "commitTag is only valid with the default profile" });
      return;
    }

    await runBenchmark({ policy, profile, commitTag });

    logWithTimestamp("Fetching latest result path...");
    let latestPath = await getLatestResultPath();
    if (!latestPath) {
      res.status(404).json({ error: "No benchmark results found" });
      return;
    }

    if (policy === "prequal") {
      const commitHash = await resolveCommitHash(commitTag);
      latestPath = await renamePrequalResults(latestPath, commitHash);
    }

    const zipName = `latest-bench-${path.basename(latestPath)}.zip`;
    logWithTimestamp(`Streaming latest benchmark result from ${latestPath} as ${zipName}`);
    streamZipFromPath(res, zipName, latestPath);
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
