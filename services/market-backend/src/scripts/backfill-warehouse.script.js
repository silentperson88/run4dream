/* eslint-disable no-console */
require("dotenv").config();
const path = require("path");
const { spawn } = require("child_process");

const BACKEND_ROOT = path.resolve(__dirname, "../..");

const parseArgs = (argv = []) => {
  const args = {
    test: false,
    dryRun: false,
    skipEod: false,
    skipScreener: false,
    from: "2011-01-01",
    tier: "CORE_EQUITY",
    screenerShards: 3,
    screenerChunk: 200,
    screenerConcurrency: 2,
    derivedShards: 4,
  };

  for (const token of argv) {
    if (token === "--test") args.test = true;
    else if (token === "--dry-run") args.dryRun = true;
    else if (token === "--skip-eod") args.skipEod = true;
    else if (token === "--skip-screener") args.skipScreener = true;
    else if (token.startsWith("--from=")) args.from = token.slice(7).trim();
    else if (token.startsWith("--tier=")) args.tier = token.slice(7).trim().toUpperCase();
    else if (token.startsWith("--screener-shards=")) {
      const n = Number(token.slice(18));
      if (Number.isFinite(n) && n >= 1) args.screenerShards = Math.min(6, Math.floor(n));
    } else if (token.startsWith("--screener-chunk=")) {
      const n = Number(token.slice(17));
      if (Number.isFinite(n) && n >= 10) args.screenerChunk = Math.floor(n);
    } else if (token.startsWith("--screener-concurrency=")) {
      const n = Number(token.slice(23));
      if (Number.isFinite(n) && n >= 1) args.screenerConcurrency = Math.min(5, Math.floor(n));
    } else if (token.startsWith("--derived-shards=")) {
      const n = Number(token.slice(17));
      if (Number.isFinite(n) && n >= 1) args.derivedShards = Math.min(8, Math.floor(n));
    }
  }

  return args;
};

const runNode = (scriptRelPath, args = [], label = scriptRelPath, dryRun = false) => {
  if (dryRun) {
    console.log(`[DRY-RUN] (${label}) node ${scriptRelPath} ${args.join(" ")}`);
    return Promise.resolve({ label, code: 0, dryRun: true });
  }

  return new Promise((resolve, reject) => {
    const fullPath = path.join(BACKEND_ROOT, scriptRelPath);
    console.log(`[backfill] START ${label}: node ${scriptRelPath} ${args.join(" ")}`);

    const child = spawn(process.execPath, [fullPath, ...args], {
      cwd: BACKEND_ROOT,
      env: process.env,
      stdio: "inherit",
    });

    child.on("error", reject);
    child.on("exit", (code) => {
      if (code === 0) {
        console.log(`[backfill] DONE ${label}`);
        resolve({ label, code: 0 });
      } else {
        reject(new Error(`${label} failed with exit code ${code}`));
      }
    });
  });
};

async function runTestSuite(opts) {
  console.log("=== Running Small-Batch Test Suite (Sequential) ===");

  if (!opts.skipEod) {
    await runNode(
      "src/scripts/sync-indices-eod.script.js",
      ["--symbol=NIFTY50", `--from=${opts.from}`],
      "test-index-nifty50",
      opts.dryRun,
    );
    await runNode(
      "src/scripts/fetch-missing-eod-history.script.js",
      [`--tier=${opts.tier}`, `--from=${opts.from}`, "--limit=5", "--delay-ms=0"],
      "test-5-equities-eod",
      opts.dryRun,
    );
    await runNode("src/scripts/apply-corporate-actions.script.js", [], "test-eod-adjust", opts.dryRun);
    await runNode("src/scripts/eod-liquidity-filter.script.js", [], "test-liquidity-filter", opts.dryRun);
    await runNode("src/workers/eod.derived-metrics.worker.js", ["--once"], "test-eod-derived", opts.dryRun);
  }

  if (!opts.skipScreener) {
    await runNode(
      "src/workers/fundamentals.parallel.worker.js",
      ["--mode=pending", `--tier=${opts.tier}`, "--once"],
      "test-screener-1-stock",
      opts.dryRun,
    );
  }
}

async function runEodStream(opts) {
  console.log("=== [Stream 1] Starting Indices + Equities EOD + Liquidity + 4-Shard Derived ===");
  await runNode(
    "src/scripts/sync-indices-eod.script.js",
    ["--core-only", `--from=${opts.from}`],
    "full-indices-eod",
    opts.dryRun,
  );

  await runNode(
    "src/scripts/fetch-missing-eod-history.script.js",
    [`--tier=${opts.tier}`, `--from=${opts.from}`, "--delay-ms=0", "--skip-derived"],
    "full-equities-eod",
    opts.dryRun,
  );

  await runNode("src/scripts/apply-corporate-actions.script.js", [], "full-eod-adjust", opts.dryRun);
  await runNode(
    "src/scripts/eod-liquidity-filter.script.js",
    ["--exclude-no-eod"],
    "full-liquidity-filter",
    opts.dryRun,
  );

  const derivedTasks = [];
  for (let idx = 0; idx < opts.derivedShards; idx += 1) {
    derivedTasks.push(
      runNode(
        "src/workers/eod.derived-metrics.worker.js",
        [`--shards=${opts.derivedShards}`, `--shard-index=${idx}`],
        `derived-shard-${idx + 1}/${opts.derivedShards}`,
        opts.dryRun,
      ),
    );
  }
  await Promise.all(derivedTasks);
}

async function runScreenerStream(opts) {
  console.log(
    `=== [Stream 2] Starting Sharded Screener (${opts.screenerShards} shards x chunk=${opts.screenerChunk} x concurrency=${opts.screenerConcurrency}) ===`,
  );

  const shardTasks = [];
  for (let idx = 0; idx < opts.screenerShards; idx += 1) {
    shardTasks.push(
      runNode(
        "src/workers/fundamentals.parallel.worker.js",
        [
          "--mode=pending",
          `--tier=${opts.tier}`,
          `--shards=${opts.screenerShards}`,
          `--shard-index=${idx}`,
          `--chunk-size=${opts.screenerChunk}`,
          `--concurrency=${opts.screenerConcurrency}`,
          "--drain",
        ],
        `screener-shard-${idx + 1}/${opts.screenerShards}`,
        opts.dryRun,
      ),
    );
  }
  await Promise.all(shardTasks);

  // Sync cap classification and statement tables for any snapshots
  await runNode("src/workers/fundamentals.overview.worker.js", [], "screener-overview-sync", opts.dryRun);
  await runNode("src/workers/fundamentals.quarterly.worker.js", [], "screener-quarterly-sync", opts.dryRun);
  await runNode("src/workers/fundamentals.split.all.worker.js", [], "screener-split-sync", opts.dryRun);
}

async function main() {
  const opts = parseArgs(process.argv.slice(2));

  if (opts.test) {
    await runTestSuite(opts);
    return;
  }

  const parallelStreams = [];
  if (!opts.skipEod) parallelStreams.push(runEodStream(opts));
  if (!opts.skipScreener) parallelStreams.push(runScreenerStream(opts));

  if (!parallelStreams.length) {
    console.log("Nothing to run (--skip-eod and --skip-screener both set).");
    return;
  }

  await Promise.all(parallelStreams);

  // Final pass merges market cap + EOD liquidity cleanly across all stocks
  await runNode("src/scripts/eod-liquidity-filter.script.js", [], "final-enrich-liquidity", opts.dryRun);
  console.log("=== Full Warehouse Backfill Complete ===");
}

main()
  .then(() => process.exit(0))
  .catch((err) => {
    console.error("[backfill] FATAL:", err?.message || err);
    process.exit(1);
  });
