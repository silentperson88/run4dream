const { pool } = require("../config/db");
const { SmartApiPriceService } = require("./smartapi.service");
const { getIstNowParts, checkTodayAngelToken } = require("./marketCalendar.service");

const smartApiPriceService = new SmartApiPriceService();

const MAX_BATCH_SIZE = 50;
const DEFAULT_PAUSE_MS = Math.max(2000, Number(process.env.INTRADAY_BATCH_PAUSE_MS || 5000));
const DEFAULT_RETENTION_DAYS = Math.max(1, Number(process.env.INTRADAY_RETENTION_DAYS || 30));
const DEFAULT_STOCK_SCOPE = String(process.env.INTRADAY_STOCK_SCOPE || "fetched").toLowerCase(); // "fetched" | "algo_only" | "all_active"
const RATE_LIMIT_COOLDOWNS_MS = [20_000, 45_000, 90_000];

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const normalizeToken = (v) => String(v ?? "").trim();

const toNum = (value, fallback = 0) => {
  if (value === null || value === undefined || value === "") return fallback;
  const n = Number(value);
  return Number.isFinite(n) ? n : fallback;
};

const pickPositive = (...values) => {
  for (const v of values) {
    const n = toNum(v, 0);
    if (n > 0) return n;
  }
  return 0;
};

const isAuthExpiredError = (err) => {
  const text = JSON.stringify(err?.response?.data || err?.message || err || "");
  return /AG8001|AG8002|INVALID\s+TOKEN|TOKEN\s+EXPIRED|UNAUTHORIZED|INVALID\s+JWT/i.test(text);
};

const isRateLimitError = (err) => {
  const status = err?.response?.status || err?.status;
  if (status === 403 || status === 429) return true;
  const text = JSON.stringify(err?.response?.data || err?.message || err || "");
  return /429|403|AB1004|RATE\s+LIMIT|TOO\s+MANY\s+REQUESTS/i.test(text);
};

const chunk = (items, size) => {
  const out = [];
  for (let i = 0; i < items.length; i += size) out.push(items.slice(i, i + size));
  return out;
};

const getBucketSnapshotTimestamp = (now = new Date()) => {
  const parts = getIstNowParts(now);
  const bucketMin = Math.floor(parts.minute / 15) * 15;
  const hh = String(parts.hour).padStart(2, "0");
  const mm = String(bucketMin).padStart(2, "0");
  return {
    tradeDate: parts.dateIso,
    snapshotTsIso: `${parts.dateIso}T${hh}:${mm}:00+05:30`,
    label: `${parts.dateIso} ${hh}:${mm} IST`,
  };
};

const fetchSnapshotTargets = async (scope = DEFAULT_STOCK_SCOPE, db = pool) => {
  const stockWhere = ["sm.is_active = TRUE", "NULLIF(TRIM(a.token), '') IS NOT NULL"];
  if (scope === "algo_only") {
    stockWhere.push("sm.is_algo_tradable = TRUE");
  } else if (scope === "fetched") {
    stockWhere.push("UPPER(COALESCE(sm.universe_tier, 'CORE_EQUITY')) IN ('CORE_EQUITY', 'ETF')");
    stockWhere.push("LOWER(COALESCE(sm.angelone_fetch_status, '')) = 'fetched'");
  }

  const [stockRes, idxRes] = await Promise.all([
    db.query(
      `
        SELECT
          'STOCK'::text AS entity_type,
          sm.id AS entity_id,
          a.symbol,
          UPPER(a.exchange) AS exchange,
          TRIM(a.token) AS token
        FROM public.active_stock a
        INNER JOIN public.stock_master sm ON sm.id = a.master_id
        WHERE ${stockWhere.join(" AND ")}
        ORDER BY UPPER(a.exchange) ASC, sm.id ASC
      `,
    ),
    db.query(
      `
        SELECT
          'INDEX'::text AS entity_type,
          id AS entity_id,
          symbol,
          UPPER(exchange) AS exchange,
          TRIM(token) AS token
        FROM public.index_master
        WHERE is_active = TRUE
          AND NULLIF(TRIM(token), '') IS NOT NULL
        ORDER BY UPPER(exchange) ASC, id ASC
      `,
    ),
  ]);

  return {
    stocks: stockRes.rows,
    indices: idxRes.rows,
  };
};

const buildSingleExchangeBatches = (items, batchSize = MAX_BATCH_SIZE) => {
  const nse = [];
  const bse = [];
  for (const row of items) {
    if (row.exchange === "BSE") bse.push(row);
    else nse.push(row);
  }
  return [
    ...chunk(nse, batchSize).map((batch) => ({ exchange: "NSE", items: batch })),
    ...chunk(bse, batchSize).map((batch) => ({ exchange: "BSE", items: batch })),
  ];
};

const fetchFullMarketDataWithRetry = async (exchange, tokenIds) => {
  for (let attempt = 0; attempt <= RATE_LIMIT_COOLDOWNS_MS.length; attempt += 1) {
    try {
      const res = await smartApiPriceService.getMarketData("FULL", tokenIds, exchange);
      const payload = res?.data?.data || res?.data || {};
      const fetched = Array.isArray(payload?.fetched) ? payload.fetched : [];
      const map = new Map();
      for (const item of fetched) {
        const tok = normalizeToken(item?.symbolToken ?? item?.symboltoken ?? item?.token);
        if (tok) map.set(tok, item);
      }
      return map;
    } catch (err) {
      if (isAuthExpiredError(err)) {
        const authErr = new Error("SmartAPI token expired or invalid.");
        authErr.isAuthExpired = true;
        throw authErr;
      }
      if (isRateLimitError(err) && attempt < RATE_LIMIT_COOLDOWNS_MS.length) {
        const waitMs = RATE_LIMIT_COOLDOWNS_MS[attempt];
        console.warn(`[intraday-15m] Rate limit on ${exchange}, cooling ${waitMs / 1000}s...`);
        await sleep(waitMs);
        continue;
      }
      throw err;
    }
  }
  throw new Error(`Exceeded rate-limit retries for ${exchange}`);
};

const persistBatchRows = async (snapshotTsIso, tradeDate, items, fetchedMap, db = pool) => {
  const records = [];
  for (const item of items) {
    const q = fetchedMap.get(normalizeToken(item.token));
    if (!q) continue;
    const ltp = pickPositive(q.ltp, q.close, q.open, q.high, q.low);
    if (!(ltp > 0)) continue;

    records.push({
      entity_type: item.entity_type,
      entity_id: Number(item.entity_id),
      symbol: item.symbol,
      exchange: item.exchange,
      token: item.token,
      ltp,
      open: toNum(q.open),
      high: toNum(q.high),
      low: toNum(q.low),
      close: toNum(q.close),
      prev_close: toNum(q.close ?? q.prevClose),
      percent_change: toNum(q.percentChange ?? q.change ?? q.netChange),
      avg_price: toNum(q.avgPrice ?? q.averagePrice),
      volume: Math.max(0, Math.round(toNum(q.tradeVolume ?? q.volume))),
      lower_circuit: toNum(q.lowerCircuit),
      upper_circuit: toNum(q.upperCircuit),
      week52_low: toNum(q.week52Low ?? q["52WeekLow"]),
      week52_high: toNum(q.week52High ?? q["52WeekHigh"]),
    });
  }

  if (!records.length) return { saved: 0, stocksUpdated: 0, indicesUpdated: 0 };

  // Bulk insert into intraday_snapshots_15m
  const vals = [];
  const tuples = records.map((r, idx) => {
    const b = idx * 20;
    vals.push(
      snapshotTsIso, tradeDate, r.entity_type, r.entity_id, r.symbol, r.exchange, r.token,
      r.ltp, r.open, r.high, r.low, r.close, r.prev_close, r.percent_change,
      r.avg_price, r.volume, r.lower_circuit, r.upper_circuit, r.week52_low, r.week52_high,
    );
    return `($${b + 1}::timestamptz,$${b + 2}::date,$${b + 3},$${b + 4}::bigint,$${b + 5},$${b + 6},$${b + 7},$${b + 8},$${b + 9},$${b + 10},$${b + 11},$${b + 12},$${b + 13},$${b + 14},$${b + 15},$${b + 16}::bigint,$${b + 17},$${b + 18},$${b + 19},$${b + 20})`;
  });

  await db.query(
    `
      INSERT INTO public.intraday_snapshots_15m (
        snapshot_ts, trade_date, entity_type, entity_id, symbol, exchange, token,
        ltp, open, high, low, close, prev_close, percent_change,
        avg_price, volume, lower_circuit, upper_circuit, week52_low, week52_high
      )
      VALUES ${tuples.join(",")}
      ON CONFLICT (snapshot_ts, entity_type, entity_id) DO UPDATE SET
        ltp = EXCLUDED.ltp,
        open = EXCLUDED.open,
        high = EXCLUDED.high,
        low = EXCLUDED.low,
        close = EXCLUDED.close,
        prev_close = EXCLUDED.prev_close,
        percent_change = EXCLUDED.percent_change,
        avg_price = EXCLUDED.avg_price,
        volume = EXCLUDED.volume,
        lower_circuit = EXCLUDED.lower_circuit,
        upper_circuit = EXCLUDED.upper_circuit,
        week52_low = EXCLUDED.week52_low,
        week52_high = EXCLUDED.week52_high
    `,
    vals,
  );

  // Also keep live snapshot fresh on active_stock and index_master
  let stocksUpdated = 0;
  let indicesUpdated = 0;
  for (const r of records) {
    if (r.entity_type === "STOCK") {
      await db.query(
        `
          UPDATE public.active_stock
          SET ltp = $2, open = $3, high = $4, low = $5, close = $6,
              percent_change = $7, avg_price = $8, volume = $9,
              lower_circuit = $10, upper_circuit = $11,
              week52_low = $12, week52_high = $13, last_update = NOW()
          WHERE master_id = $1
        `,
        [
          r.entity_id, r.ltp, r.open, r.high, r.low, r.close,
          r.percent_change, r.avg_price, r.volume,
          r.lower_circuit, r.upper_circuit, r.week52_low, r.week52_high,
        ],
      );
      stocksUpdated += 1;
    } else {
      await db.query(
        `
          UPDATE public.index_master
          SET ltp = $2, open = $3, high = $4, low = $5, close = $6,
              prev_close = $7, percent_change = $8, last_update = NOW(), updated_at = NOW()
          WHERE id = $1
        `,
        [r.entity_id, r.ltp, r.open, r.high, r.low, r.close, r.prev_close, r.percent_change],
      );
      indicesUpdated += 1;
    }
  }

  return { saved: records.length, stocksUpdated, indicesUpdated };
};

const captureIntraday15mSnapshot = async ({
  scope = DEFAULT_STOCK_SCOPE,
  pauseMs = DEFAULT_PAUSE_MS,
  skipTokenCheck = false,
} = {}) => {
  if (!skipTokenCheck) {
    const tokenStatus = await checkTodayAngelToken();
    if (!tokenStatus.isOnline) {
      return { status: "WAITING_FOR_TOKEN", reason: tokenStatus.reason, saved: 0 };
    }
  }

  const bucket = getBucketSnapshotTimestamp();
  const { stocks, indices } = await fetchSnapshotTargets(scope);
  // Capture indices FIRST (only 2-3 batches -> instant SENSEX/Nifty/VIX), then stocks
  const batches = [
    ...buildSingleExchangeBatches(indices, MAX_BATCH_SIZE),
    ...buildSingleExchangeBatches(stocks, MAX_BATCH_SIZE),
  ];

  if (!batches.length) {
    return { status: "NO_TARGETS", bucket: bucket.label, saved: 0 };
  }

  console.log(
    `[intraday-15m] START ${bucket.label} | indices=${indices.length} stocks=${stocks.length} batches=${batches.length} pause=${pauseMs}ms`,
  );

  let totalSaved = 0;
  let totalStocksUpdated = 0;
  let totalIndicesUpdated = 0;
  let failedBatches = 0;

  for (let i = 0; i < batches.length; i += 1) {
    const { exchange, items } = batches[i];
    const tokenIds = items.map((r) => normalizeToken(r.token)).filter(Boolean);
    if (!tokenIds.length) continue;

    try {
      const fetchedMap = await fetchFullMarketDataWithRetry(exchange, tokenIds);
      const res = await persistBatchRows(bucket.snapshotTsIso, bucket.tradeDate, items, fetchedMap);
      totalSaved += res.saved;
      totalStocksUpdated += res.stocksUpdated;
      totalIndicesUpdated += res.indicesUpdated;
    } catch (err) {
      if (err?.isAuthExpired) {
        console.warn("[intraday-15m] Token expired mid-run — waiting for fresh TOTP.");
        return {
          status: "WAITING_FOR_TOKEN",
          reason: "TOKEN_EXPIRED_MID_RUN",
          bucket: bucket.label,
          saved: totalSaved,
          stocksUpdated: totalStocksUpdated,
          indicesUpdated: totalIndicesUpdated,
        };
      }
      failedBatches += 1;
      console.error(`[intraday-15m] Batch ${i + 1}/${batches.length} (${exchange}) failed:`, err?.message || err);
    }

    // Always wait pauseMs after each batch DB write before next API call
    if (i < batches.length - 1 && pauseMs > 0) {
      await sleep(pauseMs);
    }
  }

  console.log(
    `[intraday-15m] DONE ${bucket.label} | saved=${totalSaved} stocks=${totalStocksUpdated} indices=${totalIndicesUpdated} failedBatches=${failedBatches}`,
  );
  return {
    status: "COMPLETED",
    bucket: bucket.label,
    saved: totalSaved,
    stocksUpdated: totalStocksUpdated,
    indicesUpdated: totalIndicesUpdated,
    failedBatches,
    batches: batches.length,
  };
};

const cleanupOldIntradaySnapshots = async (retentionDays = DEFAULT_RETENTION_DAYS, db = pool) => {
  const days = Math.max(1, Math.floor(Number(retentionDays) || DEFAULT_RETENTION_DAYS));
  const { rowCount } = await db.query(
    `DELETE FROM public.intraday_snapshots_15m WHERE trade_date < (CURRENT_DATE - $1::int)`,
    [days],
  );
  console.log(`[intraday-15m] Retention cleanup (>${days}d): deleted ${rowCount || 0} old rows.`);
  return { retentionDays: days, deletedRows: rowCount || 0 };
};

const getIntradaySnapshotStats = async (db = pool) => {
  const { rows } = await db.query(`
    SELECT
      COUNT(*)::int AS total_rows,
      COUNT(DISTINCT trade_date)::int AS total_days,
      MAX(snapshot_ts)::text AS latest_snapshot_ts,
      COUNT(*) FILTER (WHERE entity_type = 'STOCK' AND trade_date = (SELECT MAX(trade_date) FROM public.intraday_snapshots_15m))::int AS latest_day_stock_rows,
      COUNT(*) FILTER (WHERE entity_type = 'INDEX' AND trade_date = (SELECT MAX(trade_date) FROM public.intraday_snapshots_15m))::int AS latest_day_index_rows
    FROM public.intraday_snapshots_15m
  `);
  return rows[0] || {
    total_rows: 0,
    total_days: 0,
    latest_snapshot_ts: null,
    latest_day_stock_rows: 0,
    latest_day_index_rows: 0,
  };
};

module.exports = {
  DEFAULT_RETENTION_DAYS,
  DEFAULT_PAUSE_MS,
  captureIntraday15mSnapshot,
  cleanupOldIntradaySnapshots,
  getIntradaySnapshotStats,
};
