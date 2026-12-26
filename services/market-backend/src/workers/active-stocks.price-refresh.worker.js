require("dotenv").config();
const { pool, dbReady } = require("../config/db");
const activeStockService = require("../services/activestock.service");
const stockMasterService = require("../services/stockMaster.service");
const { SmartApiPriceService } = require("../services/smartapi.service");

const smartApiPriceService = new SmartApiPriceService();

const MAX_ANGEL_BATCH_SIZE = 50;
const ALLOWED_MODES = new Set(["LTP", "OHLC", "FULL"]);
const ALLOWED_EXCHANGES = new Set(["NSE", "BSE"]);
const RATE_LIMIT_COOLDOWNS_MS = [30_000, 60_000, 120_000];

const argv = process.argv.slice(2);
const readArg = (...names) => {
  for (const name of names) {
    const prefix = `--${name}=`;
    const hit = argv.find((arg) => arg.startsWith(prefix));
    if (hit) return hit.slice(prefix.length).trim();
  }
  return null;
};
const hasFlag = (...names) =>
  names.some((name) => argv.includes(`--${name}`) || argv.includes(`--${name}=true`));

const parseRuntime = () => {
  const mode = String(readArg("mode") || "FULL").toUpperCase();
  if (!ALLOWED_MODES.has(mode)) {
    throw new Error(`Invalid --mode="${mode}". Allowed: ${Array.from(ALLOWED_MODES).join(", ")}`);
  }

  const exchange = String(readArg("exchange") || "").toUpperCase();
  if (exchange && !ALLOWED_EXCHANGES.has(exchange)) {
    throw new Error(`Invalid --exchange="${exchange}". Allowed: NSE, BSE`);
  }

  const requestedBatchSize = Number(readArg("batch-size") || MAX_ANGEL_BATCH_SIZE);
  const batchSize =
    Number.isFinite(requestedBatchSize) && requestedBatchSize >= 1
      ? Math.min(MAX_ANGEL_BATCH_SIZE, Math.floor(requestedBatchSize))
      : MAX_ANGEL_BATCH_SIZE;

  const defaultPause = Number(process.env.ACTIVE_PRICE_REFRESH_PAUSE_MS || 5_000);
  const requestedPause = readArg("pause-ms");
  const pauseMsRaw = requestedPause !== null ? Number(requestedPause) : defaultPause;
  const pauseMs = Number.isFinite(pauseMsRaw) && pauseMsRaw >= 0 ? pauseMsRaw : 5_000;

  const limitRaw = Number(readArg("limit") || 0);
  const limit = Number.isFinite(limitRaw) && limitRaw > 0 ? Math.floor(limitRaw) : 0;

  return {
    mode,
    exchange,
    tier: String(readArg("tier") || "").toUpperCase(),
    batchSize,
    pauseMs,
    limit,
    once: hasFlag("once", "single", "test"),
    onlyPending: hasFlag("only-pending", "only-unverified"),
    dryRun: hasFlag("dry-run"),
    deactivateInvalid: hasFlag("deactivate-invalid"),
  };
};

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const normalizeToken = (value) => String(value ?? "").trim();

const toFiniteNumberOrNull = (value) => {
  if (value === null || value === undefined || value === "") return null;
  const num = Number(value);
  return Number.isFinite(num) ? num : null;
};

const pickPositiveNumber = (...values) => {
  for (const value of values) {
    const num = toFiniteNumberOrNull(value);
    if (num !== null && num > 0) return num;
  }
  return 0;
};

const pickNumberOrZero = (...values) => {
  for (const value of values) {
    const num = toFiniteNumberOrNull(value);
    if (num !== null) return num;
  }
  return 0;
};

const chunk = (items, size) => {
  const batches = [];
  for (let i = 0; i < items.length; i += size) {
    batches.push(items.slice(i, i + size));
  }
  return batches;
};

const isAuthExpiredError = (err) => {
  const text = JSON.stringify(err?.response?.data || err?.message || err || "");
  return /AG8001|INVALID\s+TOKEN|TOKEN\s+EXPIRED|UNAUTHORIZED|INVALID\s+JWT/i.test(text);
};

const isRateLimitError = (err) => {
  const status = err?.response?.status || err?.status;
  if (status === 403 || status === 429) return true;
  const text = JSON.stringify(err?.response?.data || err?.message || err || "");
  return /429|403|AB1004|RATE\s+LIMIT|TOO\s+MANY\s+REQUESTS|ACCESS\s+RATE/i.test(text);
};

const setAngelOneStatus = async (masterId, status, { deactivate = false } = {}) => {
  if (!masterId) return null;
  const payload = { angelone_fetch_status: status };
  if (deactivate) {
    payload.is_active = false;
  }
  return stockMasterService.updateMasterStock(Number(masterId), payload);
};

const fetchActiveStocks = async (runtime) => {
  const values = [];
  const where = ["sm.is_active = TRUE"];

  if (runtime.exchange === "NSE" || runtime.exchange === "BSE") {
    values.push(runtime.exchange);
    where.push(`UPPER(a.exchange) = $${values.length}`);
  }

  if (runtime.tier && runtime.tier !== "ALL") {
    values.push(runtime.tier);
    where.push(`UPPER(COALESCE(sm.universe_tier, 'CORE_EQUITY')) = $${values.length}`);
  }

  if (runtime.onlyPending) {
    where.push(`COALESCE(sm.angelone_fetch_status, 'not_attempted') IN ('not_attempted', 'unknown')`);
  }

  const sql = `
    SELECT
      a.id,
      a.master_id,
      a.token,
      a.symbol,
      a.name,
      UPPER(a.exchange) AS exchange,
      sm.universe_tier,
      sm.angelone_fetch_status
    FROM active_stock a
    INNER JOIN stock_master sm ON sm.id = a.master_id
    WHERE ${where.join(" AND ")}
    ORDER BY
      CASE UPPER(a.exchange)
        WHEN 'NSE' THEN 0
        WHEN 'BSE' THEN 1
        ELSE 2
      END ASC,
      a.master_id ASC
  `;

  const { rows } = await pool.query(sql, values);
  return rows;
};

/**
 * Guarantees every batch contains strictly ONE exchange (all NSE or all BSE)
 * and at most `batchSize` (<= 50) items.
 */
const buildSingleExchangeBatches = (stocks, batchSize) => {
  const nse = [];
  const bse = [];

  for (const row of stocks) {
    if (String(row.exchange || "").toUpperCase() === "BSE") {
      bse.push(row);
    } else {
      nse.push(row);
    }
  }

  return [
    ...chunk(nse, batchSize).map((items) => ({ exchange: "NSE", items })),
    ...chunk(bse, batchSize).map((items) => ({ exchange: "BSE", items })),
  ];
};

const fetchBatchMarketDataWithRetry = async (exchange, tokenIds, mode) => {
  for (let attempt = 0; attempt <= RATE_LIMIT_COOLDOWNS_MS.length; attempt += 1) {
    try {
      const res = await smartApiPriceService.getMarketData(mode, tokenIds, exchange);
      const payload = res?.data?.data || res?.data || {};
      const fetched = Array.isArray(payload?.fetched) ? payload.fetched : [];
      const rawUnfetched = Array.isArray(payload?.unfetched) ? payload.unfetched : [];

      const fetchedByToken = new Map();
      const unfetchedTokenSet = new Set();

      for (const item of fetched) {
        const token = normalizeToken(item?.symbolToken ?? item?.symboltoken ?? item?.token);
        if (token) fetchedByToken.set(token, item);
      }
      for (const item of rawUnfetched) {
        const token = normalizeToken(item?.symbolToken ?? item?.symboltoken ?? item?.token);
        if (token) unfetchedTokenSet.add(token);
      }
      for (const token of tokenIds) {
        if (!fetchedByToken.has(token) && !unfetchedTokenSet.has(token)) {
          unfetchedTokenSet.add(token);
        }
      }

      return { fetchedByToken, unfetchedTokenSet };
    } catch (err) {
      if (isAuthExpiredError(err)) {
        const authErr = new Error(
          `SmartAPI session expired or unauthorized (${err?.message || "AG8001"}). Please log in again via Smart Login.`,
        );
        authErr.isAuthExpired = true;
        throw authErr;
      }

      if (isRateLimitError(err) && attempt < RATE_LIMIT_COOLDOWNS_MS.length) {
        const waitMs = RATE_LIMIT_COOLDOWNS_MS[attempt];
        console.warn(
          `[active-price] Rate limit/403 on ${exchange} batch (attempt ${attempt + 1}/${RATE_LIMIT_COOLDOWNS_MS.length}). Cooling down ${waitMs / 1000}s...`,
        );
        await sleep(waitMs);
        continue;
      }

      throw err;
    }
  }

  throw new Error(`Exceeded rate-limit retries for ${exchange} batch`);
};

const isQuoteValid = (item) => {
  if (!item || typeof item !== "object") return false;
  return (
    pickPositiveNumber(item.ltp, item.open, item.high, item.low, item.close) > 0
  );
};

const buildPricePayload = (fetched) => {
  const ltp = pickPositiveNumber(fetched?.ltp, fetched?.close, fetched?.open, fetched?.high, fetched?.low);
  return {
    ltp,
    open: pickNumberOrZero(fetched?.open),
    high: pickNumberOrZero(fetched?.high),
    low: pickNumberOrZero(fetched?.low),
    close: pickNumberOrZero(fetched?.close),
    percentChange: pickNumberOrZero(fetched?.percentChange, fetched?.change, fetched?.netChange),
    avgPrice: pickNumberOrZero(fetched?.avgPrice, fetched?.averagePrice),
    lowerCircuit: pickNumberOrZero(fetched?.lowerCircuit),
    upperCircuit: pickNumberOrZero(fetched?.upperCircuit),
    week52Low: pickNumberOrZero(fetched?.week52Low, fetched?.["52WeekLow"]),
    week52High: pickNumberOrZero(fetched?.week52High, fetched?.["52WeekHigh"]),
  };
};

const applyBatchUpdates = async (items, priceResult, { deactivateInvalid }) => {
  const stats = {
    updated: 0,
    unfetched: 0,
    failed: 0,
    skippedTokenless: 0,
    deactivated: 0,
  };

  for (const row of items) {
    const token = normalizeToken(row.token);
    if (!token) {
      stats.skippedTokenless += 1;
      await setAngelOneStatus(row.master_id, "skipped_tokenless");
      continue;
    }

    if (priceResult.unfetchedTokenSet.has(token)) {
      stats.unfetched += 1;
      await setAngelOneStatus(row.master_id, "unfetched", { deactivate: deactivateInvalid });
      if (deactivateInvalid) stats.deactivated += 1;
      continue;
    }

    const fetched = priceResult.fetchedByToken.get(token);
    if (!isQuoteValid(fetched)) {
      stats.failed += 1;
      await setAngelOneStatus(row.master_id, "failed", { deactivate: deactivateInvalid });
      if (deactivateInvalid) stats.deactivated += 1;
      continue;
    }

    try {
      await activeStockService.updateActiveStockPriceByMasterId(
        row.master_id,
        buildPricePayload(fetched),
      );
      await setAngelOneStatus(row.master_id, "fetched");
      stats.updated += 1;
    } catch (err) {
      stats.failed += 1;
      console.error(
        `[active-price] DB update failed for ${row.exchange}:${row.symbol} (master_id=${row.master_id}):`,
        err?.message || err,
      );
    }
  }

  return stats;
};

const run = async () => {
  const runtime = parseRuntime();
  await dbReady;

  console.log(
    `[active-price] mode=${runtime.mode} | batchSize=${runtime.batchSize} | pauseMs=${runtime.pauseMs} ` +
      `| exchange=${runtime.exchange || "ALL"} | tier=${runtime.tier || "ALL"} ` +
      `| onlyPending=${runtime.onlyPending} | deactivateInvalid=${runtime.deactivateInvalid} | dryRun=${runtime.dryRun}`,
  );

  const stocks = await fetchActiveStocks(runtime);
  if (!stocks.length) {
    console.log("[active-price] No matching active stocks found.");
    return;
  }

  const effectiveLimit = runtime.once && !runtime.limit ? runtime.batchSize : runtime.limit;
  const selected = effectiveLimit > 0 ? stocks.slice(0, effectiveLimit) : stocks;
  const batches = buildSingleExchangeBatches(selected, runtime.batchSize);

  const countsByEx = selected.reduce((acc, row) => {
    const ex = row.exchange || "NSE";
    acc[ex] = (acc[ex] || 0) + 1;
    return acc;
  }, {});

  console.log(
    `[active-price] Selected ${selected.length}/${stocks.length} active stocks (${JSON.stringify(countsByEx)}) -> ${batches.length} single-exchange batch(es)`,
  );

  if (runtime.dryRun) {
    const estMinutes = ((Math.max(0, batches.length - 1) * runtime.pauseMs) / 60_000).toFixed(1);
    console.log(`[active-price] DRY RUN complete. Estimated pause time: ~${estMinutes} min.`);
    return;
  }

  const totals = {
    processed: 0,
    updated: 0,
    unfetched: 0,
    failed: 0,
    skippedTokenless: 0,
    deactivated: 0,
  };

  for (let i = 0; i < batches.length; i += 1) {
    const { exchange, items } = batches[i];
    const tokenIds = items.map((r) => normalizeToken(r.token)).filter(Boolean);

    console.log(
      `[active-price] Batch ${i + 1}/${batches.length} (${exchange}, ${items.length} stocks)...`,
    );

    if (!tokenIds.length) {
      totals.skippedTokenless += items.length;
      totals.processed += items.length;
      for (const row of items) {
        await setAngelOneStatus(row.master_id, "skipped_tokenless");
      }
      continue;
    }

    let priceResult;
    try {
      priceResult = await fetchBatchMarketDataWithRetry(exchange, tokenIds, runtime.mode);
    } catch (err) {
      if (err?.isAuthExpired) {
        console.error(`[active-price] STOPPING: ${err.message}`);
        process.exitCode = 1;
        break;
      }
      console.error(
        `[active-price] Batch ${i + 1}/${batches.length} (${exchange}) request failed:`,
        err?.response?.data || err?.message || err,
      );
      totals.failed += items.length;
      totals.processed += items.length;
      if (i < batches.length - 1 && runtime.pauseMs > 0) {
        await sleep(runtime.pauseMs);
      }
      continue;
    }

    // Apply all DB updates for this batch FIRST before sleeping
    const batchStats = await applyBatchUpdates(items, priceResult, {
      deactivateInvalid: runtime.deactivateInvalid,
    });

    totals.processed += items.length;
    totals.updated += batchStats.updated;
    totals.unfetched += batchStats.unfetched;
    totals.failed += batchStats.failed;
    totals.skippedTokenless += batchStats.skippedTokenless;
    totals.deactivated += batchStats.deactivated;

    console.log(
      `[active-price] Batch ${i + 1}/${batches.length} (${exchange}) saved | ` +
        `valid=${batchStats.updated} unfetched=${batchStats.unfetched} zero_or_failed=${batchStats.failed} ` +
        `tokenless=${batchStats.skippedTokenless} deactivated=${batchStats.deactivated}`,
    );

    if (i < batches.length - 1 && runtime.pauseMs > 0) {
      console.log(`[active-price] Waiting ${runtime.pauseMs / 1000}s before next batch...`);
      await sleep(runtime.pauseMs);
    }
  }

  console.log("\n[active-price] Summary:", totals);
};

run()
  .catch((err) => {
    console.error("[active-price] Worker crashed:", err?.message || err);
    process.exitCode = 1;
  })
  .finally(async () => {
    try {
      await pool.end();
    } catch (_) {}
    process.exit(process.exitCode || 0);
  });
