/* eslint-disable no-console */
require("dotenv").config();
const { pool, dbReady } = require("../config/db");
const indexRepo = require("../repositories/indexMarket.repository");
const { SmartApiPriceService } = require("../services/smartapi.service");
const smartApiPriceService = new SmartApiPriceService();
const {
  computeDerivedMetricsForCandles,
  toTradeDateKey,
} = require("../services/eodDerivedMetrics.service");

const parseArgs = (argv = []) => {
  const args = {
    from: "2011-01-01",
    to: null,
    symbol: null,
    coreOnly: false,
    recompute: false,
    includeToday: false,
    delayMs: 0,
    dryRun: false,
  };

  for (const token of argv) {
    if (token === "--core-only") args.coreOnly = true;
    else if (token === "--dry-run") args.dryRun = true;
    else if (token === "--recompute") args.recompute = true;
    else if (token === "--include-today") args.includeToday = true;
    else if (token.startsWith("--from=")) args.from = token.slice(7).trim();
    else if (token.startsWith("--to=")) args.to = token.slice(5).trim();
    else if (token.startsWith("--symbol=")) args.symbol = token.slice(9).trim();
    else if (token.startsWith("--delay-ms=")) {
      const n = Number(token.slice(11));
      if (Number.isFinite(n) && n >= 0) args.delayMs = n;
    }
  }

  return args;
};

const getYesterdayIsoIst = () => {
  const istNow = new Date(
    new Date().toLocaleString("en-US", { timeZone: "Asia/Kolkata" }),
  );
  istNow.setDate(istNow.getDate() - 1);
  const y = istNow.getFullYear();
  const m = String(istNow.getMonth() + 1).padStart(2, "0");
  const d = String(istNow.getDate()).padStart(2, "0");
  return `${y}-${m}-${d}`;
};

const addDaysIso = (isoDate, days) => {
  const dt = new Date(`${isoDate}T00:00:00.000Z`);
  dt.setUTCDate(dt.getUTCDate() + days);
  return dt.toISOString().slice(0, 10);
};

const snapToLastWeekdayIso = (isoDate) => {
  let cursor = isoDate;
  for (let i = 0; i < 3; i += 1) {
    const day = new Date(`${cursor}T00:00:00.000Z`).getUTCDay();
    if (day !== 0 && day !== 6) return cursor;
    cursor = addDaysIso(cursor, -1);
  }
  return cursor;
};

const getDefaultEndIsoIst = (includeToday = false) => {
  const istNow = new Date(
    new Date().toLocaleString("en-US", { timeZone: "Asia/Kolkata" }),
  );
  const hour = istNow.getHours();
  if (!includeToday || hour < 16) {
    istNow.setDate(istNow.getDate() - 1);
  }
  const y = istNow.getFullYear();
  const m = String(istNow.getMonth() + 1).padStart(2, "0");
  const d = String(istNow.getDate()).padStart(2, "0");
  return snapToLastWeekdayIso(`${y}-${m}-${d}`);
};

const buildDateChunks = (fromDate, toDate, chunkDays = 2000) => {
  const ranges = [];
  let cursor = fromDate;
  while (cursor <= toDate) {
    const candidateEnd = addDaysIso(cursor, chunkDays - 1);
    const chunkEnd = candidateEnd > toDate ? toDate : candidateEnd;
    ranges.push({ fromDate: cursor, toDate: chunkEnd });
    cursor = addDaysIso(chunkEnd, 1);
  }
  return ranges;
};

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

const pctReturn = (current, base) => {
  if (!Number.isFinite(current) || !Number.isFinite(base) || base === 0) {
    return null;
  }
  return Math.round((((current - base) / base) * 100) * 1e6) / 1e6;
};

async function recomputeIndexDerivedMetrics(indexId, db = pool) {
  const rows = await indexRepo.getIndexEodRange(
    { indexId, limit: 5000 },
    db,
  );
  if (!rows.length) return 0;

  const sorted = [...rows].sort((a, b) =>
    String(toTradeDateKey(a.trade_date)).localeCompare(
      String(toTradeDateKey(b.trade_date)),
    ),
  );
  const derived = computeDerivedMetricsForCandles(sorted);

  const payload = sorted.map((row, i) => {
    const m = derived[i] || {};
    const close = Number(row.close || 0);
    const prev1d = i >= 1 ? Number(sorted[i - 1]?.close || 0) : null;
    const prev1w = i >= 5 ? Number(sorted[i - 5]?.close || 0) : null;

    return {
      trade_date: toTradeDateKey(row.trade_date),
      dma_20: m.dma_20 ?? null,
      dma_50: m.dma_50 ?? null,
      dma_200: m.dma_200 ?? null,
      rsi_14: m.rsi_14 ?? null,
      atr_14: m.atr_14 ?? null,
      return_1d: prev1d !== null ? pctReturn(close, prev1d) : null,
      return_1w: prev1w !== null ? pctReturn(close, prev1w) : null,
      return_1m: m.return_1m ?? null,
      return_3m: m.return_3m ?? null,
      return_6m: m.return_6m ?? null,
      return_1y: m.return_1y ?? null,
    };
  });

  const BATCH_SIZE = 1000;
  for (let i = 0; i < payload.length; i += BATCH_SIZE) {
    const slice = payload.slice(i, i + BATCH_SIZE);
    await db.query(
      `
        WITH src AS (
          SELECT *
          FROM jsonb_to_recordset($2::jsonb) AS x(
            trade_date DATE,
            dma_20 NUMERIC,
            dma_50 NUMERIC,
            dma_200 NUMERIC,
            rsi_14 NUMERIC,
            atr_14 NUMERIC,
            return_1d NUMERIC,
            return_1w NUMERIC,
            return_1m NUMERIC,
            return_3m NUMERIC,
            return_6m NUMERIC,
            return_1y NUMERIC
          )
        )
        UPDATE index_eod ie
        SET
          dma_20 = src.dma_20,
          dma_50 = src.dma_50,
          dma_200 = src.dma_200,
          rsi_14 = src.rsi_14,
          atr_14 = src.atr_14,
          return_1d = src.return_1d,
          return_1w = src.return_1w,
          return_1m = src.return_1m,
          return_3m = src.return_3m,
          return_6m = src.return_6m,
          return_1y = src.return_1y,
          updated_at = NOW()
        FROM src
        WHERE ie.index_id = $1
          AND ie.trade_date = src.trade_date
      `,
      [Number(indexId), JSON.stringify(slice)],
    );
  }

  return payload.length;
}

async function getLatestIndexTradeDate(indexId, db = pool) {
  const { rows } = await db.query(
    `SELECT MAX(trade_date)::text AS latest_date FROM index_eod WHERE index_id = $1`,
    [Number(indexId)],
  );
  return rows[0]?.latest_date ? rows[0].latest_date.slice(0, 10) : null;
}

async function syncIndicesEod(rawArgs = process.argv.slice(2)) {
  const args = parseArgs(rawArgs);
  const toDate = args.to || getDefaultEndIsoIst(args.includeToday);

  let indices = [];
  if (args.symbol) {
    const one = await indexRepo.getBySymbol(args.symbol, null, pool);
    if (one) indices = [one];
  } else {
    indices = await indexRepo.listIndices({ activeOnly: true }, pool);
    if (args.coreOnly) {
      indices = indices.filter((idx) =>
        ["BENCHMARK", "BROAD_MARKET", "VOLATILITY"].includes(
          String(idx.category || "").toUpperCase(),
        ),
      );
    }
  }

  if (!indices.length) {
    console.log("No matching active indices found in index_master.");
    return { total: 0, synced: 0, skipped: 0, candlesUpserted: 0 };
  }

  let synced = 0;
  let skipped = 0;
  let candlesUpserted = 0;

  for (const idx of indices) {
    if (!idx.token) {
      console.log(
        `SKIP index ${idx.exchange}:${idx.symbol} (missing SmartAPI token)`,
      );
      skipped += 1;
      continue;
    }

    const latestStored = await getLatestIndexTradeDate(idx.id, pool);
    const effectiveFrom =
      latestStored && addDaysIso(latestStored, 1) > args.from
        ? addDaysIso(latestStored, 1)
        : args.from;

    if (effectiveFrom > toDate) {
      const updatedMetrics =
        args.recompute && !args.dryRun
          ? await recomputeIndexDerivedMetrics(idx.id, pool)
          : 0;
      console.log(
        `UP-TO-DATE ${idx.exchange}:${idx.symbol} (latest=${latestStored}, metrics_refreshed=${updatedMetrics})`,
      );
      synced += 1;
      continue;
    }

    const pendingChunks = buildDateChunks(effectiveFrom, toDate, 2000);
    if (args.dryRun) {
      console.log(
        `DRY-RUN ${idx.exchange}:${idx.symbol} token=${idx.token} range=${effectiveFrom}..${toDate} chunks=${pendingChunks.length}`,
      );
      continue;
    }

    let indexCandles = 0;
    while (pendingChunks.length) {
      const chunk = pendingChunks.shift();
      let res = null;
      let chunkErr = null;

      for (let attempt = 0; attempt < 3; attempt += 1) {
        try {
          res = await smartApiPriceService.getHistoricalCandleData({
            exchange: idx.exchange,
            symboltoken: String(idx.token),
            interval: "ONE_DAY",
            fromdate: `${chunk.fromDate} 09:15`,
            todate: `${chunk.toDate} 15:30`,
          });
          if (res && res.status !== false && Array.isArray(res.data)) {
            chunkErr = null;
            break;
          }
          chunkErr = new Error(res?.message || "Invalid/empty SmartAPI candle payload");
        } catch (err) {
          chunkErr = err;
          const msg = err?.message || String(err);
          if (/AG8001|AG8002|Invalid Token|No valid token|Token expired|TOTP/i.test(msg)) {
            throw new Error(`Stopping early: ${msg}`);
          }
        }
        if (attempt < 2) {
          const msg = String(chunkErr?.message || "");
          const isRateLimit =
            msg.includes("429") ||
            msg.includes("403") ||
            /rate|exceed|many/i.test(msg);
          await sleep((isRateLimit ? 15000 : 1500) * (attempt + 1));
        }
      }

      if (chunkErr || !res || res.status === false || !Array.isArray(res.data)) {
        console.error(
          `Stopping ${idx.exchange}:${idx.symbol} at (${chunk.fromDate}..${chunk.toDate}) to prevent mid-history gap: ${chunkErr?.message || "failed"}`,
        );
        break;
      }

      const candles = res.data;
      if (candles.length) {
        const count = await indexRepo.upsertIndexEodCandles(
          { indexRow: idx, candles, source: "smartapi" },
          pool,
        );
        indexCandles += count;
        candlesUpserted += count;

        // Guard against SmartAPI 500-candle / 2000-candle truncation on wide 1800-day chunks
        if (candles.length === 500 || candles.length >= 1950) {
          let maxIso = null;
          for (const c of candles) {
            const rawTs = Array.isArray(c) ? c[0] : c?.trade_date;
            const iso = rawTs ? String(rawTs).slice(0, 10) : null;
            if (iso && (!maxIso || iso > maxIso)) maxIso = iso;
          }
          if (maxIso && maxIso < chunk.toDate) {
            const tailStart = addDaysIso(maxIso, 1);
            if (tailStart > chunk.fromDate && tailStart <= chunk.toDate) {
              pendingChunks.unshift({ fromDate: tailStart, toDate: chunk.toDate });
            }
          }
        }
      }

      if (args.delayMs > 0) await sleep(args.delayMs);
    }

    const metricsRows = await recomputeIndexDerivedMetrics(idx.id, pool);
    console.log(
      `SYNCED ${idx.exchange}:${idx.symbol}: candles=${indexCandles}, metrics_rows=${metricsRows}`,
    );
    synced += 1;
  }

  return {
    total: indices.length,
    synced,
    skipped,
    candlesUpserted,
  };
}

if (require.main === module) {
  dbReady
    .then(() => syncIndicesEod())
    .then((summary) => {
      console.log("Index EOD Sync Summary:", summary);
      return pool.end();
    })
    .then(() => process.exit(0))
    .catch(async (err) => {
      console.error("sync-indices-eod failed:", err);
      await pool.end().catch(() => {});
      process.exit(1);
    });
}

module.exports = {
  syncIndicesEod,
  recomputeIndexDerivedMetrics,
};
