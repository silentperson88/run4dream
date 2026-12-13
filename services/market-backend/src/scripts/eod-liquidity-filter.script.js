/* eslint-disable no-console */
require("dotenv").config();
const { pool, dbReady } = require("../config/db");
const { enrichUniverse } = require("./enrich-universe.script");
const { toIstDateKey } = require("../utils/Mthods.utils");

const parseArgs = (argv = []) => {
  const args = {
    minDays: Number(process.env.ALGO_MIN_TRADED_DAYS_20D) || 15,
    minTurnover: Number(process.env.ALGO_MIN_TURNOVER_20D) || 2500000, // Rs 25 Lakhs/day
    excludeNoEod: false,
    dryRun: false,
  };

  for (const token of argv) {
    if (token === "--exclude-no-eod") args.excludeNoEod = true;
    else if (token === "--dry-run") args.dryRun = true;
    else if (token.startsWith("--min-days=")) {
      const n = Number(token.slice(11));
      if (Number.isFinite(n) && n >= 1) args.minDays = Math.floor(n);
    } else if (token.startsWith("--min-turnover=")) {
      const n = Number(token.slice(15));
      if (Number.isFinite(n) && n >= 0) args.minTurnover = n;
    }
  }

  return args;
};

async function runEodLiquidityFilter(rawArgs = process.argv.slice(2), db = pool) {
  const args = parseArgs(rawArgs);

  const { rows: sessionRows } = await db.query(
    `
      SELECT DISTINCT trade_date
      FROM eod
      ORDER BY trade_date DESC
      LIMIT 20
    `,
  );

  const windowCount = sessionRows.length;
  if (windowCount === 0) {
    console.log(
      "No EOD candles found in `eod` yet. Skipping liquidity metrics and running enrichUniverse only.",
    );
    const enrichSummary = args.dryRun ? { dryRun: true } : await enrichUniverse(db);
    return {
      windowSessions: 0,
      updatedMetrics: 0,
      excludedNoEod: 0,
      algoTradableCount: 0,
      enrichSummary,
    };
  }

  const windowEnd = toIstDateKey(sessionRows[0].trade_date);
  const windowStart = toIstDateKey(sessionRows[windowCount - 1].trade_date);
  const effectiveMinDays =
    windowCount >= 20
      ? args.minDays
      : Math.max(1, Math.min(args.minDays, Math.ceil((args.minDays / 20) * windowCount)));

  console.log(
    `EOD liquidity window: ${windowStart} .. ${windowEnd} (${windowCount} sessions), minDays=${effectiveMinDays}, minTurnover=Rs ${args.minTurnover.toLocaleString("en-IN")}`,
  );

  if (args.dryRun) {
    const { rows: preview } = await db.query(
      `
        WITH agg AS (
          SELECT
            master_id,
            COUNT(*) FILTER (WHERE volume > 0 AND close > 0)::int AS traded_days,
            COALESCE(SUM(close * volume), 0)::numeric / $3 AS avg_turnover
          FROM eod
          WHERE trade_date BETWEEN $1 AND $2
          GROUP BY master_id
        )
        SELECT
          COUNT(*) FILTER (
            WHERE sm.universe_tier = 'CORE_EQUITY'
              AND sm.exchange_status = 'ACTIVE'
              AND COALESCE(agg.traded_days, 0) >= $4
              AND COALESCE(agg.avg_turnover, 0) >= $5
          )::int AS would_be_algo_tradable,
          COUNT(*) FILTER (
            WHERE sm.universe_tier = 'CORE_EQUITY' AND COALESCE(agg.traded_days, 0) = 0
          )::int AS zero_activity_in_window
        FROM stock_master sm
        LEFT JOIN agg ON agg.master_id = sm.id
        WHERE sm.is_active = TRUE
      `,
      [windowStart, windowEnd, windowCount, effectiveMinDays, args.minTurnover],
    );

    console.log("DRY-RUN Liquidity Preview:", preview[0]);
    return {
      dryRun: true,
      windowSessions: windowCount,
      ...preview[0],
    };
  }

  const client = await db.connect();
  let enrichSummary = null;
  try {
    // 1. Refresh metadata, tier classification, and market cap before applying EOD liquidity gate
    enrichSummary = await enrichUniverse(db);

    await client.query("BEGIN");

    // 2. Update traded_days_20d & avg_daily_turnover_20d for active stocks from EOD window
    const liquidityRes = await client.query(
      `
        WITH agg AS (
          SELECT
            master_id,
            COUNT(*) FILTER (WHERE volume > 0 AND close > 0)::int AS traded_days,
            ROUND((COALESCE(SUM(close * volume), 0)::numeric / $3), 2) AS avg_turnover
          FROM eod
          WHERE trade_date BETWEEN $1 AND $2
          GROUP BY master_id
        ),
        has_any_eod AS (
          SELECT DISTINCT master_id
          FROM eod
        )
        UPDATE stock_master sm
        SET
          traded_days_20d = COALESCE(agg.traded_days, CASE WHEN h.master_id IS NOT NULL THEN 0 ELSE sm.traded_days_20d END),
          avg_daily_turnover_20d = COALESCE(agg.avg_turnover, CASE WHEN h.master_id IS NOT NULL THEN 0 ELSE sm.avg_daily_turnover_20d END),
          eod_history_status = CASE
            WHEN h.master_id IS NOT NULL THEN 'HAS_EOD_DATA'
            ELSE sm.eod_history_status
          END,
          is_algo_tradable = (
            sm.is_active = TRUE
            AND sm.universe_tier = 'CORE_EQUITY'
            AND sm.exchange_status = 'ACTIVE'
            AND COALESCE(agg.traded_days, 0) >= $4
            AND COALESCE(agg.avg_turnover, 0) >= $5
          ),
          updated_at = NOW()
        FROM (SELECT id FROM stock_master WHERE is_active = TRUE) target
        LEFT JOIN agg ON agg.master_id = target.id
        LEFT JOIN has_any_eod h ON h.master_id = target.id
        WHERE sm.id = target.id
      `,
      [windowStart, windowEnd, windowCount, effectiveMinDays, args.minTurnover],
    );

    // 2. Auto-exclude NO_EOD_DATA stocks when flagged by SmartAPI or requested via --exclude-no-eod
    let excludedNoEod = 0;
    const excludeCondition = args.excludeNoEod
      ? `sm.is_active = TRUE AND NOT EXISTS (SELECT 1 FROM eod e WHERE e.master_id = sm.id)`
      : `sm.is_active = TRUE AND sm.eod_history_status = 'NO_EOD_DATA' AND NOT EXISTS (SELECT 1 FROM eod e WHERE e.master_id = sm.id)`;

    const excludedRes = await client.query(
      `
        UPDATE stock_master sm
        SET
          universe_tier = 'EXCLUDED',
          eod_history_status = 'NO_EOD_DATA',
          is_active = FALSE,
          is_algo_tradable = FALSE,
          updated_at = NOW()
        WHERE ${excludeCondition}
      `,
    );
    excludedNoEod = excludedRes.rowCount || 0;

    // 3. Mirror active & tradable flags back to active_stock
    await client.query(
      `
        UPDATE active_stock a
        SET
          is_active = sm.is_active,
          last_update = NOW()
        FROM stock_master sm
        WHERE a.master_id = sm.id
          AND a.is_active IS DISTINCT FROM sm.is_active
      `,
    );

    await client.query("COMMIT");

    const { rows: countRows } = await db.query(
      `
        SELECT
          COUNT(*) FILTER (WHERE is_active = TRUE)::int AS active_count,
          COUNT(*) FILTER (WHERE is_algo_tradable = TRUE)::int AS algo_tradable_count,
          COUNT(*) FILTER (WHERE traded_days_20d > 0)::int AS with_recent_eod_count
        FROM stock_master
      `,
    );

    return {
      windowSessions: windowCount,
      updatedMetrics: liquidityRes.rowCount || 0,
      excludedNoEod,
      ...(countRows[0] || {}),
      enrichSummary,
    };
  } catch (err) {
    await client.query("ROLLBACK").catch(() => {});
    throw err;
  } finally {
    client.release();
  }
}

if (require.main === module) {
  dbReady
    .then(() => runEodLiquidityFilter())
    .then((summary) => {
      console.log("EOD Liquidity Filter Summary:", summary);
      return pool.end();
    })
    .then(() => process.exit(0))
    .catch(async (err) => {
      console.error("eod-liquidity-filter failed:", err);
      await pool.end().catch(() => {});
      process.exit(1);
    });
}

module.exports = {
  runEodLiquidityFilter,
};
