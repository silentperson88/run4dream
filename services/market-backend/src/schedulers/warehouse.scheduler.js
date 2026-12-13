/* eslint-disable no-console */
require("dotenv").config();
const path = require("path");
const cron = require("node-cron");
const { spawn } = require("child_process");

const BACKEND_ROOT = path.resolve(__dirname, "../..");
const TIMEZONE = process.env.WAREHOUSE_CRON_TZ || "Asia/Kolkata";

const activeJobs = new Set();
const scheduledTasks = [];

const runNodeScript = (scriptRelPath, args = [], label = scriptRelPath) =>
  new Promise((resolve, reject) => {
    const fullScriptPath = path.join(BACKEND_ROOT, scriptRelPath);
    console.log(`[scheduler] START ${label}: node ${scriptRelPath} ${args.join(" ")}`);

    const child = spawn(process.execPath, [fullScriptPath, ...args], {
      cwd: BACKEND_ROOT,
      env: process.env,
      stdio: "inherit",
    });

    child.on("error", (err) => {
      console.error(`[scheduler] ERROR spawning ${label}:`, err.message);
      reject(err);
    });

    child.on("exit", (code) => {
      if (code === 0) {
        console.log(`[scheduler] DONE ${label} (exit=0)`);
        resolve({ label, code: 0 });
      } else {
        const err = new Error(`${label} exited with code ${code}`);
        console.error(`[scheduler] FAILED ${label}:`, err.message);
        reject(err);
      }
    });
  });

const withLock = async (jobName, fn) => {
  if (activeJobs.has(jobName)) {
    console.log(`[scheduler] SKIP ${jobName}: previous run still active.`);
    return { skipped: true, jobName };
  }
  activeJobs.add(jobName);
  const startedAt = Date.now();
  try {
    const result = await fn();
    const elapsedSec = ((Date.now() - startedAt) / 1000).toFixed(1);
    console.log(`[scheduler] COMPLETED ${jobName} in ${elapsedSec}s`);
    return { skipped: false, jobName, elapsedSec, result };
  } catch (err) {
    console.error(`[scheduler] JOB FAILED ${jobName}:`, err?.message || err);
    return { skipped: false, jobName, error: err?.message || String(err) };
  } finally {
    activeJobs.delete(jobName);
  }
};

async function runMorningUniverseJob() {
  return withLock("morning-universe", async () => {
    await runNodeScript(
      "src/scripts/rawstocks.script.js",
      [],
      "rawstocks-refresh",
    ).catch((err) => {
      console.warn("[scheduler] rawstocks remote refresh skipped/warn:", err.message);
    });
    await runNodeScript("src/scripts/reclassify-rawstocks.script.js", [], "reclassify-rawstocks");
    await runNodeScript("src/scripts/enrich-universe.script.js", [], "enrich-universe");
  });
}

async function runPostMarketEodPipeline({ includeToday = true, excludeNoEod = false } = {}) {
  return withLock("post-market-eod", async () => {
    const eodArgs = ["--tier=CORE_EQUITY", "--delay-ms=0"];
    const idxArgs = ["--core-only"];
    if (includeToday) {
      eodArgs.push("--include-today");
      idxArgs.push("--include-today");
    }

    await runNodeScript("src/scripts/sync-indices-eod.script.js", idxArgs, "sync-indices-eod");
    await runNodeScript("src/scripts/fetch-missing-eod-history.script.js", eodArgs, "sync-equities-eod");
    await runNodeScript("src/scripts/apply-corporate-actions.script.js", [], "apply-corporate-actions");

    const liqArgs = excludeNoEod ? ["--exclude-no-eod"] : [];
    await runNodeScript("src/scripts/eod-liquidity-filter.script.js", liqArgs, "eod-liquidity-filter");
    await runNodeScript("src/workers/eod.derived-metrics.worker.js", [], "eod-derived-metrics");
  });
}

async function runNightlyFundamentalsJob({ limit = 250, concurrency = 4 } = {}) {
  return withLock("nightly-fundamentals", async () => {
    await runNodeScript(
      "src/workers/fundamentals.parallel.worker.js",
      [
        "--mode=pending",
        "--tier=CORE_EQUITY",
        `--limit=${limit}`,
        `--concurrency=${concurrency}`,
      ],
      "fundamentals-scrape-batch",
    );
    await runNodeScript("src/workers/fundamentals.overview.worker.js", [], "fundamentals-overview");
    await runNodeScript("src/workers/fundamentals.quarterly.worker.js", [], "fundamentals-quarterly");
    await runNodeScript("src/workers/fundamentals.split.all.worker.js", [], "fundamentals-split-all");
  });
}

function startWarehouseScheduler() {
  if (scheduledTasks.length) return scheduledTasks;

  // 08:30 IST Mon-Fri: ScripMaster & Universe metadata update before market open
  const morningCron = process.env.CRON_MORNING_UNIVERSE || "30 8 * * 1-5";
  // 16:15 IST Mon-Fri: Daily EOD indices + equities delta -> adj -> liquidity -> derived indicators
  const postMarketCron = process.env.CRON_POST_MARKET_EOD || "15 16 * * 1-5";
  // 02:00 IST Daily: Incremental Screener fundamentals + Market Cap + split statement tables
  const nightlyFundCron = process.env.CRON_NIGHTLY_FUNDAMENTALS || "0 2 * * *";

  scheduledTasks.push(
    cron.schedule(
      morningCron,
      () => {
        runMorningUniverseJob();
      },
      { timezone: TIMEZONE },
    ),
    cron.schedule(
      postMarketCron,
      () => {
        runPostMarketEodPipeline({ includeToday: true, excludeNoEod: false });
      },
      { timezone: TIMEZONE },
    ),
    cron.schedule(
      nightlyFundCron,
      () => {
        runNightlyFundamentalsJob({
          limit: Number(process.env.CRON_FUNDAMENTALS_LIMIT || 250),
          concurrency: Number(process.env.CRON_FUNDAMENTALS_CONCURRENCY || 4),
        });
      },
      { timezone: TIMEZONE },
    ),
  );

  console.log(`[scheduler] Warehouse cron active (tz=${TIMEZONE}):`);
  console.log(`  - Morning Universe : ${morningCron}`);
  console.log(`  - Post-Market EOD  : ${postMarketCron}`);
  console.log(`  - Nightly Screener : ${nightlyFundCron}`);
  return scheduledTasks;
}

if (require.main === module) {
  const argv = process.argv.slice(2);
  const dryRun = argv.includes("--dry-run");
  const runNowArg = argv.find((a) => a.startsWith("--run-now="));
  const runNow = runNowArg ? runNowArg.slice(10).trim().toLowerCase() : null;

  if (dryRun) {
    console.log("[scheduler] DRY-RUN configuration:", {
      timezone: TIMEZONE,
      morningCron: process.env.CRON_MORNING_UNIVERSE || "30 8 * * 1-5",
      postMarketCron: process.env.CRON_POST_MARKET_EOD || "15 16 * * 1-5",
      nightlyFundCron: process.env.CRON_NIGHTLY_FUNDAMENTALS || "0 2 * * *",
    });
    process.exit(0);
  }

  if (runNow) {
    const exec = async () => {
      if (runNow === "morning") await runMorningUniverseJob();
      else if (runNow === "post-market") await runPostMarketEodPipeline({ includeToday: true });
      else if (runNow === "fundamentals") await runNightlyFundamentalsJob();
      else throw new Error(`Unknown --run-now=${runNow}. Use morning | post-market | fundamentals`);
    };
    exec()
      .then(() => process.exit(0))
      .catch((err) => {
        console.error("[scheduler] Immediate run failed:", err.message);
        process.exit(1);
      });
  } else {
    startWarehouseScheduler();
    const shutdown = () => {
      console.log("[scheduler] Stopping cron tasks...");
      scheduledTasks.forEach((t) => t.stop());
      process.exit(0);
    };
    process.on("SIGINT", shutdown);
    process.on("SIGTERM", shutdown);
  }
}

module.exports = {
  startWarehouseScheduler,
  runMorningUniverseJob,
  runPostMarketEodPipeline,
  runNightlyFundamentalsJob,
};
