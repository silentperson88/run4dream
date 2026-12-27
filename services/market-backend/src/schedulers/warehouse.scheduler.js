/* eslint-disable no-console */
require("dotenv").config();
const path = require("path");
const cron = require("node-cron");
const { spawn } = require("child_process");
const { dbReady, pool } = require("../config/db");
const {
  IST_TZ,
  getIstNowParts,
  getDayStatus,
  isWithinTradingWindow,
  checkTodayAngelToken,
} = require("../services/marketCalendar.service");
const {
  DEFAULT_RETENTION_DAYS,
  DEFAULT_PAUSE_MS,
  captureIntraday15mSnapshot,
  cleanupOldIntradaySnapshots,
} = require("../services/intradaySnapshot.service");
const {
  sendTelegramAlert,
  buildMorningReminderKeyboard,
  startTelegramBot,
  stopTelegramBot,
} = require("../services/telegramBot.service");

const BACKEND_ROOT = path.resolve(__dirname, "../..");
const TIMEZONE = IST_TZ;

const activeJobs = new Set();
const scheduledTasks = [];
const state = {
  lastReminderDate: null,
  pendingEodDate: null,
  lastEodSuccessDate: null,
};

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

const maybeRemindTokenMissing = async (dateIso, contextLabel = "trading session") => {
  if (state.lastReminderDate === dateIso) return;
  state.lastReminderDate = dateIso;
  const msg = [
    `<b>🔑 Angel One Login Needed (${dateIso})</b>`,
    `Context: ${contextLabel}`,
    `Reply with your <b>6-digit TOTP</b> to activate today's token, or tap below if today is a market holiday.`,
  ].join("\n");
  await sendTelegramAlert(msg, buildMorningReminderKeyboard(dateIso));
};

async function runMorningCheckJob() {
  return withLock("morning-check", async () => {
    const day = await getDayStatus();
    if (!day.isTradingDay) {
      console.log(`[scheduler] Morning skip (${day.dateIso}): ${day.isHoliday ? `Holiday (${day.holidayReason})` : "Weekend"}`);
      return { skippedDay: true };
    }

    const token = await checkTodayAngelToken();
    if (!token.isOnline) {
      console.log(`[scheduler] WAITING_FOR_TOKEN (${day.dateIso}): ${token.reason}`);
      await maybeRemindTokenMissing(day.dateIso, "08:30 AM pre-market check");
    } else {
      await sendTelegramAlert(`🟢 <b>Pre-market OK (${day.dateIso})</b> — Angel One token active. 15-min snapshots armed.`);
    }

    if (String(process.env.CRON_REFRESH_RAWSTOCKS || "false").toLowerCase() === "true") {
      await runNodeScript("src/scripts/rawstocks.script.js", [], "rawstocks-refresh").catch((err) => {
        console.warn("[scheduler] rawstocks remote refresh skipped/warn:", err.message);
      });
      await runNodeScript("src/scripts/reclassify-rawstocks.script.js", [], "reclassify-rawstocks");
      await runNodeScript("src/scripts/enrich-universe.script.js", [], "enrich-universe");
    }
    return { tokenOnline: token.isOnline };
  });
}

async function runIntradaySnapshotJob({ manual = false } = {}) {
  return withLock("intraday-15m", async () => {
    const ist = getIstNowParts();
    const day = await getDayStatus(ist.dateIso);

    if (!manual) {
      if (!day.isTradingDay) {
        console.log(`[scheduler] Intraday skip (${day.dateIso}): non-trading day.`);
        return { skippedDay: true };
      }
      if (!isWithinTradingWindow(ist)) {
        return { skippedWindow: true };
      }
    }

    const token = await checkTodayAngelToken();
    if (!token.isOnline) {
      console.log(`[scheduler] Intraday WAITING_FOR_TOKEN (${day.dateIso}): ${token.reason}`);
      if (manual) {
        await sendTelegramAlert("🟡 <b>WAITING_FOR_TOKEN</b> — send your 6-digit TOTP first, then run snapshot.");
      } else {
        await maybeRemindTokenMissing(day.dateIso, "Intraday 15-min snapshot waiting for token");
      }
      return { status: "WAITING_FOR_TOKEN" };
    }

    const res = await captureIntraday15mSnapshot({ pauseMs: DEFAULT_PAUSE_MS });
    if (res.status === "WAITING_FOR_TOKEN") {
      await maybeRemindTokenMissing(day.dateIso, "Angel One token expired mid-session");
    } else if (manual) {
      await sendTelegramAlert(
        `✅ <b>Snapshot Complete (${res.bucket})</b>\nSaved: <b>${res.saved}</b> · Stocks: <b>${res.stocksUpdated}</b> · Indices: <b>${res.indicesUpdated}</b> · Failed batches: <b>${res.failedBatches || 0}</b>`,
      );
    }
    return res;
  });
}

async function runPostMarketEodPipeline({ includeToday = true, excludeNoEod = false, manual = false } = {}) {
  return withLock("post-market-eod", async () => {
    const day = await getDayStatus();
    if (!manual && !day.isTradingDay) {
      console.log(`[scheduler] Post-market EOD skip (${day.dateIso}): non-trading day.`);
      return { skippedDay: true };
    }

    // Always run 30-day rolling cleanup even if waiting for token
    const cleanup = await cleanupOldIntradaySnapshots(DEFAULT_RETENTION_DAYS);

    const token = await checkTodayAngelToken();
    if (!token.isOnline) {
      state.pendingEodDate = day.dateIso;
      console.log(`[scheduler] EOD WAITING_FOR_TOKEN (${day.dateIso}) — will auto-run once TOTP is provided.`);
      await maybeRemindTokenMissing(day.dateIso, "4:15 PM daily EOD sync waiting for token");
      return { status: "WAITING_FOR_TOKEN", cleanup };
    }

    const eodArgs = ["--tier=CORE_EQUITY,ETF", "--only-fetched", "--delay-ms=500"];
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

    state.pendingEodDate = null;
    state.lastEodSuccessDate = day.dateIso;

    await sendTelegramAlert(
      `✅ <b>Daily EOD Complete (${day.dateIso})</b>\nIndices + Equities + Corporate Actions + Liquidity + Derived updated.\nIntraday cleanup (>${cleanup.retentionDays}d): removed <b>${cleanup.deletedRows}</b> rows.`,
    );
    return { status: "COMPLETED", cleanup };
  });
}

async function runNightlyFundamentalsJob({ limit = 250, concurrency = 2 } = {}) {
  return withLock("nightly-fundamentals", async () => {
    await runNodeScript(
      "src/workers/fundamentals.parallel.worker.js",
      [
        "--mode=pending",
        "--tier=CORE_EQUITY",
        "--only-fetched",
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

const handleTokenRefreshed = async () => {
  const ist = getIstNowParts();
  const day = await getDayStatus(ist.dateIso);
  if (!day.isTradingDay) return;

  if (isWithinTradingWindow(ist)) {
    console.log("[scheduler] Token refreshed during market hours — triggering immediate 15-min snapshot.");
    await runIntradaySnapshotJob({ manual: false });
  } else if (state.pendingEodDate === day.dateIso || (ist.totalMinutes >= 16 * 60 + 15 && state.lastEodSuccessDate !== day.dateIso)) {
    console.log("[scheduler] Token refreshed after close with pending EOD — triggering daily EOD now.");
    await runPostMarketEodPipeline({ includeToday: true, manual: false });
  }
};

function startWarehouseScheduler() {
  if (scheduledTasks.length) return scheduledTasks;

  const morningCron = process.env.CRON_MORNING_CHECK || "30 8 * * 1-5";
  const intradayCron = process.env.CRON_INTRADAY_15M || "*/15 9-15 * * 1-5";
  const postMarketCron = process.env.CRON_POST_MARKET_EOD || "15 16 * * 1-5";
  const nightlyFundCron = process.env.CRON_NIGHTLY_FUNDAMENTALS || "0 2 * * *";

  scheduledTasks.push(
    cron.schedule(morningCron, () => { runMorningCheckJob(); }, { timezone: TIMEZONE }),
    cron.schedule(intradayCron, () => { runIntradaySnapshotJob({ manual: false }); }, { timezone: TIMEZONE }),
    cron.schedule(postMarketCron, () => { runPostMarketEodPipeline({ includeToday: true }); }, { timezone: TIMEZONE }),
  );

  if (String(process.env.CRON_ENABLE_NIGHTLY_FUNDAMENTALS || "false").toLowerCase() === "true") {
    scheduledTasks.push(
      cron.schedule(
        nightlyFundCron,
        () => {
          runNightlyFundamentalsJob({
            limit: Number(process.env.CRON_FUNDAMENTALS_LIMIT || 250),
            concurrency: Number(process.env.CRON_FUNDAMENTALS_CONCURRENCY || 2),
          });
        },
        { timezone: TIMEZONE },
      ),
    );
  }

  startTelegramBot({
    onTokenRefreshed: handleTokenRefreshed,
    onRunSnapshot: runIntradaySnapshotJob,
    onRunEod: (opts) => runPostMarketEodPipeline({ includeToday: true, ...opts }),
  });

  console.log(`[scheduler] Active (tz=${TIMEZONE}, retention=${DEFAULT_RETENTION_DAYS}d, pause=${DEFAULT_PAUSE_MS}ms):`);
  console.log(`  - Morning Check/Alert : ${morningCron}`);
  console.log(`  - Intraday 15m (FULL) : ${intradayCron} (stocks + indices, 09:15-15:35 IST)`);
  console.log(`  - Post-Market EOD     : ${postMarketCron} (+ rolling ${DEFAULT_RETENTION_DAYS}d cleanup)`);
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
      retentionDays: DEFAULT_RETENTION_DAYS,
      intradayPauseMs: DEFAULT_PAUSE_MS,
      morningCron: process.env.CRON_MORNING_CHECK || "30 8 * * 1-5",
      intradayCron: process.env.CRON_INTRADAY_15M || "*/15 9-15 * * 1-5",
      postMarketCron: process.env.CRON_POST_MARKET_EOD || "15 16 * * 1-5",
    });
    process.exit(0);
  }

  dbReady
    .then(async () => {
      if (runNow) {
        if (runNow === "morning") await runMorningCheckJob();
        else if (runNow === "intraday") await runIntradaySnapshotJob({ manual: true });
        else if (runNow === "cleanup") await cleanupOldIntradaySnapshots(DEFAULT_RETENTION_DAYS);
        else if (runNow === "post-market" || runNow === "eod") await runPostMarketEodPipeline({ includeToday: true, manual: true });
        else if (runNow === "fundamentals") await runNightlyFundamentalsJob();
        else throw new Error(`Unknown --run-now=${runNow}. Use morning | intraday | cleanup | eod | fundamentals`);
        await pool.end().catch(() => {});
        process.exit(0);
      } else {
        startWarehouseScheduler();
        const shutdown = async () => {
          console.log("[scheduler] Stopping cron tasks & Telegram bot...");
          stopTelegramBot();
          scheduledTasks.forEach((t) => t.stop());
          await pool.end().catch(() => {});
          process.exit(0);
        };
        process.on("SIGINT", shutdown);
        process.on("SIGTERM", shutdown);
      }
    })
    .catch(async (err) => {
      console.error("[scheduler] Startup failed:", err?.message || err);
      await pool.end().catch(() => {});
      process.exit(1);
    });
}

module.exports = {
  startWarehouseScheduler,
  runMorningCheckJob,
  runIntradaySnapshotJob,
  runPostMarketEodPipeline,
  runNightlyFundamentalsJob,
};
