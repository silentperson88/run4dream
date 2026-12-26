require("dotenv").config();
const {
  fetchEodByMasterIdRangeChunked,
} = require("../services/stockOhlcEod.service");
const masterService = require("../services/stockMaster.service");
const eodRepo = require("../repositories/eod.repository");
const { toIstDateKey } = require("../utils/Mthods.utils");

const CLI_ARGS = process.argv.slice(2);
const readArg = (name, fallback = null) => {
  const prefix = `--${name}=`;
  const hit = CLI_ARGS.find((arg) => arg.startsWith(prefix));
  return hit ? hit.slice(prefix.length).trim() : fallback;
};
const hasFlag = (name) =>
  CLI_ARGS.includes(`--${name}`) || CLI_ARGS.includes(`--${name}=true`);

const DELAY_MS = Math.max(
  0,
  Number(readArg("delay-ms") ?? process.env.EOD_HISTORY_DELAY_MS ?? 400),
);
const FROM_DATE =
  readArg("from") || process.env.EOD_HISTORY_FROM_DATE || "2011-01-01";
const TARGET_MASTER_ID = readArg("master-id") ? Number(readArg("master-id")) : null;
const TARGET_TIER = String(readArg("tier", "CORE_EQUITY")).toUpperCase();
const LIMIT = Math.max(0, Number(readArg("limit", "0")) || 0);
const LEGACY_FILTER = hasFlag("legacy-filter");
const ONLY_FETCHED = hasFlag("only-fetched");
const INCLUDE_LAST_STORED = hasFlag("overlap-last-day");
const INCLUDE_TODAY = hasFlag("include-today");
const SKIP_DERIVED = hasFlag("skip-derived");

const getIndiaNowParts = () => {
  const formatter = new Intl.DateTimeFormat("en-CA", {
    timeZone: "Asia/Kolkata",
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
    hour12: false,
  });

  const parts = formatter.formatToParts(new Date());
  const values = parts.reduce((acc, part) => {
    if (part.type !== "literal") acc[part.type] = part.value;
    return acc;
  }, {});

  return {
    dateIso: `${values.year}-${values.month}-${values.day}`,
    hour: Number(values.hour || 0),
    minute: Number(values.minute || 0),
    second: Number(values.second || 0),
  };
};

const addDaysToIso = (isoDate, days) => {
  const date = new Date(`${isoDate}T00:00:00.000Z`);
  date.setUTCDate(date.getUTCDate() + days);
  return date.toISOString().slice(0, 10);
};

const diffDaysIso = (fromIso, toIso) => {
  const a = new Date(`${fromIso}T00:00:00.000Z`).getTime();
  const b = new Date(`${toIso}T00:00:00.000Z`).getTime();
  return Math.floor((b - a) / 86400000);
};

const snapToLastWeekdayIso = (isoDate) => {
  let cursor = isoDate;
  for (let i = 0; i < 3; i += 1) {
    const day = new Date(`${cursor}T00:00:00.000Z`).getUTCDay();
    if (day !== 0 && day !== 6) return cursor;
    cursor = addDaysToIso(cursor, -1);
  }
  return cursor;
};

const INDIA_NOW = getIndiaNowParts();
const TODAY_ISO = INDIA_NOW.dateIso;
const RAW_DEFAULT_TO_DATE =
  INCLUDE_TODAY && (INDIA_NOW.hour > 16 || (INDIA_NOW.hour === 16 && INDIA_NOW.minute >= 0))
    ? TODAY_ISO
    : addDaysToIso(TODAY_ISO, -1);
const DEFAULT_TO_DATE = snapToLastWeekdayIso(RAW_DEFAULT_TO_DATE);
const TO_DATE = readArg("to") || DEFAULT_TO_DATE;

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

const safeIsoDate = (value) => toIstDateKey(value);

function getMissingHistoryStocks(rows = []) {
  const dedup = new Map();
  for (const row of rows) {
    const id = Number(row?.master_id || row?.id);
    if (!Number.isFinite(id) || id <= 0) continue;
    if (!dedup.has(id)) dedup.set(id, row);
  }
  return Array.from(dedup.values()).sort((a, b) => {
    const tierOrder = { CORE_EQUITY: 0, ETF: 1, SME_T2T_WATCH: 2 };
    const ta = tierOrder[String(a.universe_tier || "CORE_EQUITY").toUpperCase()] ?? 3;
    const tb = tierOrder[String(b.universe_tier || "CORE_EQUITY").toUpperCase()] ?? 3;
    if (ta !== tb) return ta - tb;
    const ea = String(a.exchange || "").toUpperCase() === "NSE" ? 0 : 1;
    const eb = String(b.exchange || "").toUpperCase() === "NSE" ? 0 : 1;
    if (ea !== eb) return ea - eb;
    return Number(a.master_id) - Number(b.master_id);
  });
}

function isRowEligible(row) {
  if (!row?.is_active || !row?.token) return false;
  if (String(row?.eod_history_status || "").toUpperCase() === "NO_EOD_DATA") {
    return false;
  }

  if (LEGACY_FILTER) {
    return (
      String(row?.angelone_fetch_status || "").toLowerCase() === "fetched" &&
      String(row?.screener_status || "").toUpperCase() === "VALID"
    );
  }

  if (ONLY_FETCHED && String(row?.angelone_fetch_status || "").toLowerCase() !== "fetched") {
    return false;
  }

  const tier = String(row?.universe_tier || "CORE_EQUITY").toUpperCase();
  if (tier === "EXCLUDED") return false;
  if (TARGET_TIER === "ALL") return true;

  const allowed = new Set(TARGET_TIER.split(",").map((s) => s.trim()).filter(Boolean));
  return allowed.has(tier);
}

async function fetchHistoryForStock(masterOrId) {
  const preloaded = typeof masterOrId === "object" && masterOrId !== null ? masterOrId : null;
  const masterId = Number(preloaded ? (preloaded.master_id || preloaded.id) : masterOrId);
  const master = preloaded || (await masterService.getMasterStockById(masterId));
  if (!master) {
    throw new Error(`Invalid master_id: ${masterId}`);
  }

  if (!isRowEligible(master)) {
    throw new Error(
      `Stock master_id=${masterId} is not eligible (tier=${master.universe_tier}, active=${master.is_active}, eodStatus=${master.eod_history_status})`,
    );
  }

  const listingIso = master.listing_date ? safeIsoDate(master.listing_date) : null;
  const stockFromDate = listingIso && listingIso > FROM_DATE ? listingIso : FROM_DATE;
  const hasPreloadedLatest = preloaded && Object.prototype.hasOwnProperty.call(preloaded, "latestTradeDate");

  const result = await fetchEodByMasterIdRangeChunked({
    master_id: Number(masterId),
    symboltoken: master.token,
    symbol: master.symbol,
    fromDate: stockFromDate,
    toDate: TO_DATE,
    exchange: master.exchange,
    includeLastStoredDate: INCLUDE_LAST_STORED,
    latestStoredDateOverride: hasPreloadedLatest ? preloaded.latestTradeDate : undefined,
    skipDerived: SKIP_DERIVED,
  });

  let actualFromDate = null;
  let actualToDate = null;
  if (Array.isArray(result?.data) && result.data.length) {
    for (const candle of result.data) {
      const isoDate = safeIsoDate(candle?.date);
      if (!isoDate) continue;
      if (!actualFromDate || isoDate < actualFromDate) actualFromDate = isoDate;
      if (!actualToDate || isoDate > actualToDate) actualToDate = isoDate;
    }
  }

  const hasNewCandles = Number(result?.count || 0) > 0;
  const hasStoredHistory = Boolean(result?.latestStoredDate) || hasNewCandles;

  if (hasNewCandles) {
    await masterService.updateHistoryCoverage(masterId, {
      requestedFromDate: FROM_DATE,
      requestedToDate: TO_DATE,
      actualFromDate,
      actualToDate,
    });
  }

  // Only mark NO_EOD_DATA if we queried at least 30 calendar days with zero chunk failures and zero candles exist
  const spanDays = diffDaysIso(result?.effectiveFromDate || FROM_DATE, TO_DATE);
  let nextStatus = master.eod_history_status || null;
  if (hasStoredHistory) {
    nextStatus = "HAS_EOD_DATA";
  } else if (spanDays >= 30 && Number(result?.failedChunks || 0) === 0) {
    nextStatus = "NO_EOD_DATA";
  }

  if (nextStatus && nextStatus !== master.eod_history_status) {
    await masterService.updateMasterStock(masterId, { eod_history_status: nextStatus });
  }

  return {
    skipped: false,
    statusUpdatedTo: nextStatus,
    count: Number(result?.count || 0),
    chunks: Array.isArray(result?.chunks) ? result.chunks.length : 0,
    latestStoredDate: result?.latestStoredDate || null,
    effectiveFromDate: result?.effectiveFromDate || null,
    message: result?.message || "",
  };
}

async function run() {
  if (FROM_DATE > TO_DATE) {
    throw new Error(`from (${FROM_DATE}) must be <= to (${TO_DATE})`);
  }

  console.log(
    `Starting missing EOD history fetch | tier=${TARGET_TIER} | onlyFetched=${ONLY_FETCHED} | from=${FROM_DATE} | to=${TO_DATE} | overlapLastDay=${INCLUDE_LAST_STORED} | delayMs=${DELAY_MS} | limit=${LIMIT || "ALL"} | masterId=${Number.isFinite(TARGET_MASTER_ID) ? TARGET_MASTER_ID : "ALL"}`,
  );

  const { pool, dbReady } = require("../config/db");
  await dbReady;

  const whereClauses = [
    "sm.is_active = TRUE",
    "sm.token IS NOT NULL",
    "UPPER(COALESCE(sm.eod_history_status, '')) <> 'NO_EOD_DATA'",
    "UPPER(COALESCE(sm.universe_tier, 'CORE_EQUITY')) <> 'EXCLUDED'",
  ];
  const params = [];

  if (LEGACY_FILTER) {
    whereClauses.push("LOWER(COALESCE(sm.angelone_fetch_status, '')) = 'fetched'");
    whereClauses.push("UPPER(COALESCE(sm.screener_status, '')) = 'VALID'");
  } else {
    if (ONLY_FETCHED) {
      whereClauses.push("LOWER(COALESCE(sm.angelone_fetch_status, '')) = 'fetched'");
    }
    if (TARGET_TIER !== "ALL") {
      const allowedTiers = TARGET_TIER.split(",").map((s) => s.trim().toUpperCase()).filter(Boolean);
      params.push(allowedTiers);
      whereClauses.push(`UPPER(COALESCE(sm.universe_tier, 'CORE_EQUITY')) = ANY($${params.length}::text[])`);
    }
  }

  if (Number.isFinite(TARGET_MASTER_ID)) {
    params.push(TARGET_MASTER_ID);
    whereClauses.push(`sm.id = $${params.length}`);
  }

  params.push(TO_DATE);
  const toDateIdx = params.length;
  const pendingCond = INCLUDE_LAST_STORED
    ? `latest_trade_date <= $${toDateIdx}::date`
    : `latest_trade_date < $${toDateIdx}::date`;
  const syncedCond = INCLUDE_LAST_STORED
    ? `latest_trade_date > $${toDateIdx}::date`
    : `latest_trade_date >= $${toDateIdx}::date`;

  const { rows: sqlRows } = await pool.query(
    `
      WITH latest_eod AS (
        SELECT master_id, MAX(trade_date)::date AS latest_trade_date
        FROM eod
        GROUP BY master_id
      ),
      eligible AS (
        SELECT
          sm.*,
          sm.id AS master_id,
          e.latest_trade_date
        FROM stock_master sm
        LEFT JOIN latest_eod e ON e.master_id = sm.id
        WHERE ${whereClauses.join(" AND ")}
      )
      SELECT
        (SELECT COUNT(*)::int FROM eligible) AS total_eligible,
        (SELECT COUNT(*)::int FROM eligible WHERE latest_trade_date IS NOT NULL AND ${syncedCond}) AS already_synced,
        el.*
      FROM eligible el
      WHERE el.latest_trade_date IS NULL
         OR ${pendingCond}
    `,
    params,
  );

  // Use clean JS sorting & limit without extra queries
  const totalEligible = sqlRows[0]?.total_eligible || 0;
  let upToDateSkipped = sqlRows[0]?.already_synced || 0;
  if (!sqlRows.length) {
    const countRes = await pool.query(
      `SELECT COUNT(*)::int AS cnt FROM stock_master sm WHERE ${whereClauses.join(" AND ")}`,
      params.slice(0, params.length - 1),
    );
    upToDateSkipped = countRes.rows[0]?.cnt || 0;
  }

  const needingFetch = sqlRows.map((row) => ({
    ...row,
    master_id: Number(row.id),
    latestTradeDate: row.latest_trade_date ? safeIsoDate(row.latest_trade_date) : null,
  }));

  const totalPending = needingFetch.length;
  let targets = getMissingHistoryStocks(needingFetch);
  if (LIMIT > 0) {
    targets = targets.slice(0, LIMIT);
  }

  console.log(
    `Eligible=${totalEligible || (upToDateSkipped + totalPending)} | alreadySyncedSkipped=${upToDateSkipped} | pendingToFetch=${totalPending} | runningBatch=${targets.length} | skipDerived=${SKIP_DERIVED}`,
  );

  if (!targets.length) {
    console.log("All eligible stocks are already up to date through", TO_DATE);
    return;
  }

  let success = 0;
  let failed = 0;
  let consecutiveRateLimits = 0;
  const RATE_COOLDOWN_MS = [60000, 120000, 300000];

  for (let i = 0; i < targets.length; i += 1) {
    const row = targets[i];
    const masterId = Number(row.master_id);
    const label = `${row.symbol || row.name} (${row.exchange}, master_id=${masterId})`;

    try {
      const result = await fetchHistoryForStock(row);
      success += 1;
      consecutiveRateLimits = 0;
      console.log(
        `[${i + 1}/${targets.length}] ${label} -> saved=${result.count}, from=${result.effectiveFromDate}, chunks=${result.chunks}, status=${result.statusUpdatedTo}`,
      );
    } catch (error) {
      const msg =
        error?.response?.data?.message ||
        error?.response?.data?.error?.message ||
        error?.message;
      const strMsg = String(msg || "");
      console.error(`[${i + 1}/${targets.length}] Failed ${label}: ${msg}`);

      if (/AG8001|AG8002|Invalid Token|No valid token|Token expired|TOTP/i.test(strMsg)) {
        failed += 1;
        console.error("Stopping early: Angel One TOTP session required.");
        break;
      }

      const isRateLimit =
        strMsg.includes("403") ||
        strMsg.includes("429") ||
        /rate|exceed|many/i.test(strMsg);

      if (isRateLimit) {
        consecutiveRateLimits += 1;
        if (consecutiveRateLimits <= RATE_COOLDOWN_MS.length) {
          const waitMs = RATE_COOLDOWN_MS[consecutiveRateLimits - 1];
          console.warn(
            `SmartAPI rate/403 block (${consecutiveRateLimits}/${RATE_COOLDOWN_MS.length}). Cooling down ${Math.round(waitMs / 1000)}s and retrying ${label}...`,
          );
          await sleep(waitMs);
          i -= 1; // retry the same stock after cooldown
          continue;
        }
        failed += 1;
        console.error(
          "Stopping early: SmartAPI 403/429 rate-limit persisted after 8 min cooldown. Re-run later to resume seamlessly.",
        );
        break;
      }

      consecutiveRateLimits = 0;
      failed += 1;
    }

    if (i < targets.length - 1 && DELAY_MS > 0) {
      await sleep(DELAY_MS);
    }
  }

  console.log("\nMissing EOD history job completed.", {
    upToDateSkipped,
    totalTargets: targets.length,
    success,
    failed,
    fromDate: FROM_DATE,
    toDate: TO_DATE,
  });
}

run()
  .catch((err) => {
    console.error("Fatal error:", err.message);
    process.exitCode = 1;
  })
  .finally(async () => {
    try {
      const { pool } = require("../config/db");
      await pool.end();
    } catch (_) {}
    process.exit(process.exitCode || 0);
  });
