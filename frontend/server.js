const path = require("path");
const fs = require("fs");
const fsp = fs.promises;
const express = require("express");
const archiver = require("archiver");
const { execFile } = require("child_process");

const app = express();
app.use(express.json());

const PORT = process.env.PORT || 3000;
const DEFAULT_PROFILE = "realistic";
const DEFAULT_POLICY = "prequal";
const REPO_DIR = path.join(process.cwd(), "19b");
const BENCH_DIR = path.join(REPO_DIR, "bench");
const RESULTS_DIR = path.join(BENCH_DIR, "results");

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
    await execFileAsync("git", ["-C", REPO_DIR, "checkout", commitTag], { cwd: process.cwd() });
    return;
  }

  await execFileAsync("git", ["-C", REPO_DIR, "checkout", "main"], { cwd: process.cwd() });
  await execFileAsync("git", ["-C", REPO_DIR, "pull", "origin", "main"], { cwd: process.cwd() });
}

async function runBenchmark({ policy, profile, commitTag }) {
  console.log(`Running benchmark with policy=${policy}, profile=${profile}, commitTag=${commitTag}`);
  console.log("Ensuring repo is ready...");
  await ensureRepo();
  console.log("Checking out commit...");
  await checkoutCommit(commitTag, profile);

  if (!fs.existsSync(BENCH_DIR)) {
    throw new Error(`Bench directory not found at ${BENCH_DIR}`);
  }

  const args = ["bench/run.py", "--policy", policy, "--profile", profile];
  // await execFileAsync("python", args, { cwd: REPO_DIR });
  console.log(`Skipping benchmark run for fast testing: python ${args.join(" ")}`);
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
    console.log("/results")
    streamZipOfResults(res);
  })
);

app.post(
  "/bench",
  wrapQueued(async (req, res) => {
    console.log("/bench")
    const policy = req.body?.policy || DEFAULT_POLICY;
    const profile = req.body?.profile || DEFAULT_PROFILE;
    const commitTag = req.body?.commitTag || null;

    if (profile !== DEFAULT_PROFILE && commitTag) {
      res.status(400).json({ error: "commitTag is only valid with the default profile" });
      return;
    }

    await runBenchmark({ policy, profile, commitTag });

    const latestPath = await getLatestResultPath();
    if (!latestPath) {
      res.status(404).json({ error: "No benchmark results found" });
      return;
    }

    const zipName = `latest-bench-${path.basename(latestPath)}.zip`;
    streamZipFromPath(res, zipName, latestPath);
  })
);

app.listen(PORT, () => {
  console.log(`Bench runner listening on port ${PORT}`);
});
