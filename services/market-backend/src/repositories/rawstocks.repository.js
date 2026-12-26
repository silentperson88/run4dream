const { pool } = require("../config/db");
const { toNullableNumber, syncSerialSequence } = require("./common");
const { normalizeSymbolForMatch, normalizeNameForMatch, TRAILING_SYMBOL_SUFFIX_PATTERN } = require("../utils/stockSymbolMatch");
const { classifyScrip } = require("../utils/scripClassifier");

const normalizeRawStock = (row = {}) => ({
  ...row,
  exchange: row.exch_seg,
  security_code: row.security_code,
  tick_size: toNullableNumber(row.tick_size),
});

const getById = async (id, db = pool) => {
  const { rows } = await db.query(`SELECT * FROM rawstocks WHERE id = $1 LIMIT 1`, [
    Number(id),
  ]);
  return rows[0] ? normalizeRawStock(rows[0]) : null;
};

const getByToken = async (token, db = pool) => {
  const { rows } = await db.query(`SELECT * FROM rawstocks WHERE token = $1 LIMIT 1`, [
    String(token ?? "").trim(),
  ]);
  return rows[0] ? normalizeRawStock(rows[0]) : null;
};

const getBySymbolAndExchange = async (symbol, exchange, db = pool) => {
  const { rows } = await db.query(
    `SELECT * FROM rawstocks WHERE symbol = $1 AND upper(exch_seg) = upper($2) LIMIT 1`,
    [String(symbol ?? "").trim(), String(exchange ?? "").trim()],
  );
  return rows[0] ? normalizeRawStock(rows[0]) : null;
};

const getBySymbol = async (symbol, db = pool) => {
  const { rows } = await db.query(
    `SELECT * FROM rawstocks WHERE symbol = $1 LIMIT 1`,
    [String(symbol ?? "").trim()],
  );
  return rows[0] ? normalizeRawStock(rows[0]) : null;
};

const getByNormalizedSymbol = async (symbol, db = pool) => {
  const key = normalizeSymbolForMatch(symbol);
  if (!key) return null;
  const { rows } = await db.query(
    `
      SELECT *
      FROM rawstocks
      WHERE regexp_replace(regexp_replace(upper(symbol), '${TRAILING_SYMBOL_SUFFIX_PATTERN}', '', 'gi'),
                           '[^A-Z0-9]+', '', 'g') = $1
      LIMIT 1
    `,
    [key],
  );
  return rows[0] ? normalizeRawStock(rows[0]) : null;
};

const getByName = async (name, db = pool) => {
  const key = normalizeNameForMatch(name);
  if (!key) return null;
  const { rows } = await db.query(
    `
      SELECT *
      FROM rawstocks
      WHERE regexp_replace(lower(name), '[^a-z0-9]+', '', 'g')
        = $1
      LIMIT 1
    `,
    [key.toLowerCase()],
  );
  return rows[0] ? normalizeRawStock(rows[0]) : null;
};

const create = async (data = {}, db = pool) => {
  const token = String(data.token ?? "").trim() || null;
  const symbol = String(data.symbol ?? "").trim();
  const name = String(data.name ?? "").trim();
  const exchSeg = String(data.exchange ?? data.exch_seg ?? "").trim().toUpperCase();
  const instrumentType = String(data.instrumenttype ?? "").trim().toUpperCase();
  const lotsize = Number(data.lotsize ?? data.lot ?? 1);
  const tickSize = toNullableNumber(data.tick_size ?? data.tickSize);

  if (!symbol || !name || !exchSeg) {
    throw new Error("symbol, name and exchange are required");
  }

  const classified = classifyScrip({
    token,
    symbol,
    name,
    exchSeg,
    instrumentType,
  });

  const params = [
    token,
    symbol,
    name,
    exchSeg,
    instrumentType,
    classified.assetClass,
    classified.series,
    classified.isTradableCandidate,
    Number.isFinite(lotsize) ? lotsize : 1,
    tickSize,
    String(data.status ?? (token ? "pending" : "missing_token")).trim() || (token ? "pending" : "missing_token"),
    String(data.security_code ?? data.securityCode ?? "").trim() || null,
  ];

  const insertRawStock = async () => {
    await syncSerialSequence(db, "rawstocks", "id");
    const { rows } = await db.query(
      `
        INSERT INTO rawstocks (
          token, symbol, name, exch_seg, instrumenttype, asset_class, series,
          is_tradable_candidate, lotsize, tick_size, status, security_code
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
        ON CONFLICT (exch_seg, token) WHERE token IS NOT NULL DO UPDATE SET
          symbol = EXCLUDED.symbol,
          name = EXCLUDED.name,
          instrumenttype = EXCLUDED.instrumenttype,
          asset_class = EXCLUDED.asset_class,
          series = EXCLUDED.series,
          is_tradable_candidate = EXCLUDED.is_tradable_candidate,
          lotsize = EXCLUDED.lotsize,
          tick_size = EXCLUDED.tick_size,
          security_code = EXCLUDED.security_code,
          status = EXCLUDED.status,
          last_synced_at = NOW()
        RETURNING *
      `,
      params,
    );
    return rows[0] ? normalizeRawStock(rows[0]) : null;
  };

  return insertRawStock();
};

const updateById = async (id, data = {}, db = pool) => {
  const sets = [];
  const values = [Number(id)];

  Object.entries(data).forEach(([key, value]) => {
    const col = key === "exchange" ? "exch_seg" : key;
    values.push(value);
    sets.push(`${col} = $${values.length}`);
  });

  if (!sets.length) return getById(id, db);

  const { rows } = await db.query(
    `UPDATE rawstocks SET ${sets.join(", ")} WHERE id = $1 RETURNING *`,
    values,
  );
  return rows[0] ? normalizeRawStock(rows[0]) : null;
};

const list = async (
  { page = 1, limit = 200, search = "", exchanges = [] } = {},
  db = pool,
) => {
  const offset = (Number(page) - 1) * Number(limit);
  const where = [];
  const values = [];

  if (Array.isArray(exchanges) && exchanges.length) {
    const normalizedExchanges = exchanges.map((x) => String(x).toUpperCase());
    values.push(normalizedExchanges);
    where.push(`upper(exch_seg) = ANY($${values.length})`);
  }

  if (search && search.trim()) {
    values.push(`%${search.trim().toLowerCase()}%`);
    where.push(
      `(lower(symbol) LIKE $${values.length} OR lower(name) LIKE $${values.length} OR lower(token) LIKE $${values.length})`,
    );
  }

  const whereClause = where.length ? `WHERE ${where.join(" AND ")}` : "";

  values.push(Number(limit));
  const limitIdx = values.length;
  values.push(offset);
  const offsetIdx = values.length;
  const whereValuesCount = values.length - 2;

  const dataSql = `
    SELECT *
    FROM rawstocks
    ${whereClause}
    ORDER BY symbol ASC
    LIMIT $${limitIdx} OFFSET $${offsetIdx}
  `;

  const countSql = `SELECT COUNT(*)::int AS total FROM rawstocks ${whereClause}`;

  const [dataRes, countRes] = await Promise.all([
    db.query(dataSql, values),
    db.query(countSql, values.slice(0, whereValuesCount)),
  ]);

  return {
    data: dataRes.rows.map(normalizeRawStock),
    total: Number(countRes.rows[0]?.total || 0),
    page: Number(page),
    limit: Number(limit),
  };
};

const getSummaryBySegmentAndAssetClass = async (db = pool) => {
  const { rows } = await db.query(`
    SELECT
      COALESCE(NULLIF(TRIM(UPPER(r.exch_seg)), ''), 'UNKNOWN') AS exch_seg,
      COALESCE(NULLIF(TRIM(UPPER(r.asset_class)), ''), 'UNCLASSIFIED') AS asset_class,
      COUNT(*)::int AS total_count,
      COUNT(*) FILTER (WHERE LOWER(r.status) = 'approved')::int AS approved_count,
      COUNT(*) FILTER (WHERE LOWER(r.status) = 'pending')::int AS pending_count,
      COUNT(*) FILTER (WHERE LOWER(r.status) = 'rejected')::int AS rejected_count,
      COUNT(*) FILTER (WHERE r.is_tradable_candidate = TRUE)::int AS tradable_candidate_count,
      COUNT(sm.id)::int AS in_stock_master_count,
      COUNT(sm.id) FILTER (WHERE sm.is_active = TRUE)::int AS active_in_master_count,
      COUNT(im.id)::int AS in_index_master_count,
      MIN(r.symbol) AS sample_1,
      MAX(r.symbol) AS sample_2
    FROM rawstocks r
    LEFT JOIN stock_master sm ON sm.raw_stock_id = r.id
    LEFT JOIN index_master im ON im.raw_stock_id = r.id
    GROUP BY 1, 2
    ORDER BY
      CASE WHEN COALESCE(NULLIF(TRIM(UPPER(r.exch_seg)), ''), 'UNKNOWN') IN ('NSE', 'BSE') THEN 0 ELSE 1 END ASC,
      1 ASC,
      total_count DESC
  `);

  return rows;
};

module.exports = {
  normalizeRawStock,
  getById,
  getByToken,
  getBySymbolAndExchange,
  getBySymbol,
  getByNormalizedSymbol,
  getByName,
  create,
  updateById,
  list,
  getSummaryBySegmentAndAssetClass,
};
