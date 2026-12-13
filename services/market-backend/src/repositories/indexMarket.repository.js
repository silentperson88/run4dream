const { pool } = require("../config/db");
const { toIstDateKey } = require("../utils/Mthods.utils");

async function listIndices({ exchange, category, activeOnly = true } = {}, db = pool) {
  const where = [];
  const values = [];

  if (activeOnly) {
    where.push("is_active = TRUE");
  }
  if (exchange) {
    values.push(String(exchange).trim().toUpperCase());
    where.push(`upper(exchange) = $${values.length}`);
  }
  if (category) {
    values.push(String(category).trim().toUpperCase());
    where.push(`upper(category) = $${values.length}`);
  }

  const whereClause = where.length ? `WHERE ${where.join(" AND ")}` : "";
  const { rows } = await db.query(
    `
      SELECT *
      FROM index_master
      ${whereClause}
      ORDER BY
        CASE category
          WHEN 'BENCHMARK' THEN 0
          WHEN 'BROAD_MARKET' THEN 1
          WHEN 'VOLATILITY' THEN 2
          ELSE 3
        END,
        symbol ASC
    `,
    values,
  );
  return rows;
}

async function getBySymbol(symbol, exchange, db = pool) {
  const cleanSymbol = String(symbol || "").trim();
  if (!cleanSymbol) return null;

  const values = [cleanSymbol];
  let exchangeSql = "";
  if (exchange) {
    values.push(String(exchange).trim().toUpperCase());
    exchangeSql = `AND upper(exchange) = $${values.length}`;
  }

  const { rows } = await db.query(
    `
      SELECT *
      FROM index_master
      WHERE regexp_replace(upper(symbol), '[^A-Z0-9]+', '', 'g')
        = regexp_replace(upper($1), '[^A-Z0-9]+', '', 'g')
        ${exchangeSql}
      ORDER BY CASE WHEN exchange = 'NSE' THEN 0 ELSE 1 END
      LIMIT 1
    `,
    values,
  );
  return rows[0] || null;
}

async function getIndexEodRange({ indexId, fromDate, toDate, limit = 500 }, db = pool) {
  const values = [Number(indexId)];
  const where = ["index_id = $1"];

  if (fromDate) {
    values.push(fromDate);
    where.push(`trade_date >= $${values.length}::date`);
  }
  if (toDate) {
    values.push(toDate);
    where.push(`trade_date <= $${values.length}::date`);
  }

  values.push(Math.min(Math.max(Number(limit) || 500, 1), 5000));
  const limitIdx = values.length;

  const { rows } = await db.query(
    `
      SELECT *
      FROM index_eod
      WHERE ${where.join(" AND ")}
      ORDER BY trade_date ASC
      LIMIT $${limitIdx}
    `,
    values,
  );
  return rows;
}

async function upsertIndexEodCandles({ indexRow, candles = [], source = "smartapi" }, db = pool) {
  if (!indexRow || !candles.length) return 0;

  const values = [];
  const tuples = [];

  for (const candle of candles) {
    // SmartAPI candle format: [timestamp, open, high, low, close, volume]
    const ts = Array.isArray(candle) ? candle[0] : candle.trade_date;
    const tradeDate = toIstDateKey(ts);
    if (!tradeDate || !/^\d{4}-\d{2}-\d{2}$/.test(tradeDate)) continue;

    const open = Number(Array.isArray(candle) ? candle[1] : candle.open) || 0;
    const high = Number(Array.isArray(candle) ? candle[2] : candle.high) || 0;
    const low = Number(Array.isArray(candle) ? candle[3] : candle.low) || 0;
    const close = Number(Array.isArray(candle) ? candle[4] : candle.close) || 0;
    const volume = Math.max(0, Math.trunc(Number(Array.isArray(candle) ? candle[5] : candle.volume) || 0));

    const offset = values.length;
    values.push(
      Number(indexRow.id),
      indexRow.symbol,
      indexRow.exchange,
      tradeDate,
      open,
      high,
      low,
      close,
      volume,
      source,
    );
    tuples.push(
      `($${offset + 1},$${offset + 2},$${offset + 3},$${offset + 4}::date,$${offset + 5},$${offset + 6},$${offset + 7},$${offset + 8},$${offset + 9},$${offset + 10})`,
    );
  }

  if (!tuples.length) return 0;

  await db.query(
    `
      INSERT INTO index_eod (
        index_id, symbol, exchange, trade_date, open, high, low, close, volume, source
      )
      VALUES ${tuples.join(",")}
      ON CONFLICT (index_id, trade_date)
      DO UPDATE SET
        open = COALESCE(NULLIF(index_eod.open, 0), EXCLUDED.open),
        high = GREATEST(index_eod.high, EXCLUDED.high),
        low = CASE
          WHEN COALESCE(index_eod.low, 0) <= 0 THEN EXCLUDED.low
          WHEN COALESCE(EXCLUDED.low, 0) <= 0 THEN index_eod.low
          ELSE LEAST(index_eod.low, EXCLUDED.low)
        END,
        close = EXCLUDED.close,
        volume = GREATEST(index_eod.volume, EXCLUDED.volume),
        source = EXCLUDED.source,
        updated_at = NOW()
    `,
    values,
  );

  // Refresh latest snapshot & history range on index_master
  await db.query(
    `
      UPDATE index_master im
      SET
        open = latest.open,
        high = latest.high,
        low = latest.low,
        close = latest.close,
        ltp = latest.close,
        prev_close = COALESCE(prev.close, latest.close),
        percent_change = CASE
          WHEN COALESCE(prev.close, 0) > 0
            THEN ROUND(((latest.close - prev.close) / prev.close) * 100, 4)
          ELSE 0
        END,
        history_range = bounds.min_date::text || ' to ' || bounds.max_date::text,
        eod_history_status = 'HAS_EOD_DATA',
        last_update = NOW(),
        updated_at = NOW()
      FROM (
        SELECT open, high, low, close, trade_date
        FROM index_eod
        WHERE index_id = $1
        ORDER BY trade_date DESC
        LIMIT 1
      ) latest
      LEFT JOIN LATERAL (
        SELECT close
        FROM index_eod
        WHERE index_id = $1 AND trade_date < latest.trade_date
        ORDER BY trade_date DESC
        LIMIT 1
      ) prev ON TRUE
      CROSS JOIN (
        SELECT MIN(trade_date) AS min_date, MAX(trade_date) AS max_date
        FROM index_eod
        WHERE index_id = $1
      ) bounds
      WHERE im.id = $1
    `,
    [Number(indexRow.id)],
  );

  return tuples.length;
}

module.exports = {
  listIndices,
  getBySymbol,
  getIndexEodRange,
  upsertIndexEodCandles,
};
