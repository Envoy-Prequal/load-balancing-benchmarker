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
    changeOrigin: true,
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

  await execFileAsync("git", ["fetch", "--tags", "origin"], { cwd: REPO_DIR });
}

async function gitCheckout(commitSha, branch = DEFAULT_BRANCH) {
  await ensureRepo();

  // Clean up local history
  await execFileAsync("git", ["fetch", "origin", "--prune"], { cwd: REPO_DIR });

  if (commitSha) {
    // Fetch commit if it's not already present, then check it out in detached HEAD state
    await execFileAsync("git", ["fetch", "origin", commitSha], { cwd: REPO_DIR });
    await execFileAsync("git", ["switch", "--detach", commitSha], { cwd: REPO_DIR });
    return;
  }

  await execFileAsync("git", ["checkout", "-B", branch, `origin/${branch}`], { cwd: REPO_DIR });
}

async function runBenchmark({ policy, profile, commitSha, branch }) {
  logWithTimestamp(`Running benchmark with policy=${policy}, profile=${profile}, commitSha=${commitSha}, branch=${branch}`);
  logWithTimestamp("Checking out commit...");
  await gitCheckout(commitSha, branch);

  logWithTimestamp("Running benchmark...");
  try {
    const { stdout } = await execFileAsync("python",
      ["bench/run.py", "--extensive", "--policy", policy, "--profile", profile],
      { cwd: REPO_DIR, }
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

async function runComparisonTable() {
  logWithTimestamp("Running comparison table...");
  const { stdout } = await execFileAsync("python", ["bench/compare.py"], {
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

async function getLatestResultPath(benchmarkOutput) {
  const matchLine = benchmarkOutput
    ?.split(/\r?\n/)
    .findLast((line) => line.includes("results in ") || line.includes("Errored, find error log in "));
  return matchLine?.split("results in ")[1]?.trim() ||
    matchLine?.split("Errored, find error log in ")[1]?.trim();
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

    const benchmarkOutput = await runBenchmark({ policy, profile, commitSha, branch });

    let latestPath = await getLatestResultPath(benchmarkOutput);
    if (!latestPath) {
      res.status(404).json({ error: "No benchmark results found" });
      return;
    }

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
