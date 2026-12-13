/* eslint-disable no-console */
require("dotenv").config();
const { pool, dbReady } = require("../config/db");

const parseArgs = (argv = []) => {
  const args = {
    masterId: null,
    symbol: null,
    dryRun: false,
  };

  for (const token of argv) {
    if (token === "--dry-run") args.dryRun = true;
    else if (token.startsWith("--master-id=")) {
      const n = Number(token.slice(12));
      if (Number.isFinite(n) && n > 0) args.masterId = Math.floor(n);
    } else if (token.startsWith("--symbol=")) {
      args.symbol = token.slice(9).trim().toUpperCase();
    }
  }

  return args;
};

async function applyCorporateActions(rawArgs = process.argv.slice(2), db = pool) {
  const args = parseArgs(rawArgs);

  const filterClauses = ["ca.action_type IN ('SPLIT', 'BONUS', 'RIGHTS', 'DEMERGER')"];
  const params = [];

  if (args.masterId) {
    params.push(args.masterId);
    filterClauses.push(`ca.master_id = $${params.length}`);
  } else if (args.symbol) {
    params.push(args.symbol);
    filterClauses.push(`UPPER(ca.symbol) = $${params.length}`);
  }

  const { rows: actionCountRows } = await db.query(
    `
      SELECT COUNT(*)::int AS total_actions, COUNT(DISTINCT ca.master_id)::int AS stocks_with_actions
      FROM corporate_actions ca
      WHERE ${filterClauses.join(" AND ")}
    `,
    params,
  );
  const { total_actions: totalActions, stocks_with_actions: stocksWithActions } =
    actionCountRows[0] || { total_actions: 0, stocks_with_actions: 0 };

  if (args.dryRun) {
    const { rows: nullCloseRows } = await db.query(
      `SELECT COUNT(*)::int AS missing_adj_close FROM eod WHERE adj_close IS NULL`,
    );
    return {
      dryRun: true,
      totalActions,
      stocksWithActions,
      missingAdjClose: nullCloseRows[0]?.missing_adj_close || 0,
    };
  }

  // 1. Backfill default adj_factor = 1 & adj_close = close where adj_close is missing
  const defaultBackfillRes = await db.query(
    `
      UPDATE eod
      SET
        adj_factor = COALESCE(adj_factor, 1),
        adj_close = ROUND((close * COALESCE(adj_factor, 1))::numeric, 6)
      WHERE adj_close IS NULL
    `,
  );

  let adjustedRows = 0;
  if (totalActions > 0) {
    // 2. Recompute cumulative backward adjustment factor from all corporate actions after trade_date
    const adjRes = await db.query(
      `
        WITH normalized_actions AS (
          SELECT
            ca.master_id,
            ca.ex_date,
            CASE
              WHEN ca.adj_multiplier IS NOT NULL AND ca.adj_multiplier > 0 AND ca.adj_multiplier <> 1
                THEN ca.adj_multiplier::double precision
              WHEN ca.action_type = 'SPLIT'
                AND COALESCE(ca.ratio_numerator, 0) > 0
                AND COALESCE(ca.ratio_denominator, 0) > 0
                THEN (ca.ratio_denominator / ca.ratio_numerator)::double precision
              WHEN ca.action_type = 'BONUS'
                AND COALESCE(ca.ratio_numerator, 0) > 0
                AND COALESCE(ca.ratio_denominator, 0) > 0
                THEN (ca.ratio_denominator / (ca.ratio_numerator + ca.ratio_denominator))::double precision
              ELSE 1::double precision
            END AS eff_multiplier
          FROM corporate_actions ca
          WHERE ${filterClauses.join(" AND ")}
        ),
        affected_masters AS (
          SELECT DISTINCT master_id
          FROM normalized_actions
          WHERE eff_multiplier > 0 AND eff_multiplier <> 1
        ),
        computed AS (
          SELECT
            e.master_id,
            e.trade_date,
            ROUND(
              COALESCE(
                EXP(
                  SUM(LN(na.eff_multiplier))
                    FILTER (WHERE na.ex_date > e.trade_date AND na.eff_multiplier > 0)
                ),
                1
              )::numeric,
              8
            ) AS new_adj_factor
          FROM eod e
          INNER JOIN affected_masters am ON am.master_id = e.master_id
          LEFT JOIN normalized_actions na ON na.master_id = e.master_id
          GROUP BY e.master_id, e.trade_date
        )
        UPDATE eod e
        SET
          adj_factor = c.new_adj_factor,
          adj_close = ROUND((e.close * c.new_adj_factor)::numeric, 6),
          updated_at = NOW()
        FROM computed c
        WHERE e.master_id = c.master_id
          AND e.trade_date = c.trade_date
          AND (
            e.adj_factor IS DISTINCT FROM c.new_adj_factor
            OR e.adj_close IS DISTINCT FROM ROUND((e.close * c.new_adj_factor)::numeric, 6)
          )
      `,
      params,
    );
    adjustedRows = adjRes.rowCount || 0;
  }

  return {
    totalActions,
    stocksWithActions,
    defaultBackfilledRows: defaultBackfillRes.rowCount || 0,
    adjustedRows,
  };
}

if (require.main === module) {
  dbReady
    .then(() => applyCorporateActions())
    .then((summary) => {
      console.log("Corporate Actions Adjustment Summary:", summary);
      return pool.end();
    })
    .then(() => process.exit(0))
    .catch(async (err) => {
      console.error("apply-corporate-actions failed:", err);
      await pool.end().catch(() => {});
      process.exit(1);
    });
}

module.exports = {
  applyCorporateActions,
};
