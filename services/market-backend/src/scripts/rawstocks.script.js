require("dotenv").config();
const axios = require("axios");
const { pool, dbReady } = require("../config/db");
const { classifyScrip } = require("../utils/scripClassifier");

const SCRIP_MASTER_URLS = [
  process.env.ANGEL_SCRIP_MASTER_URL ||
    "https://margincalculator.angelbroking.com/OpenAPI_File/files/OpenAPIScripMaster.json",
  "https://margincalculator.angelone.in/OpenAPI_File/files/OpenAPIScripMaster.json",
];
const BATCH_SIZE = Math.max(100, Number(process.env.RAWSTOCKS_SEED_BATCH_SIZE || 2000));

const toInt = (value, fallback = 1) => {
  const n = Number(value);
  return Number.isFinite(n) && n > 0 ? Math.trunc(n) : fallback;
};

const toNullableNumber = (value) => {
  if (value === null || value === undefined || value === "") return null;
  const n = Number(value);
  return Number.isFinite(n) ? n : null;
};

const toBool = (value) =>
  value === true || String(value || "").trim().toLowerCase() === "true";

function normalizeRecord(entry = {}) {
  const token = String(entry.token || "").trim();
  const symbol = String(entry.symbol || "").trim();
  const exchSeg = String(entry.exch_seg || entry.exchange || "").trim().toUpperCase();
  const name = String(entry.name || symbol).trim();

  if (!token || !symbol || !exchSeg) return null;

  const instrumentType = String(entry.instrumenttype ?? "").trim();
  const classified = classifyScrip({
    token,
    symbol,
    name,
    exchSeg,
    instrumentType,
  });

  return {
    token,
    symbol,
    name,
    exch_seg: exchSeg,
    instrumenttype: instrumentType,
    asset_class: classified.assetClass,
    series: classified.series,
    expiry: String(entry.expiry || "").trim(),
    strike: toNullableNumber(entry.strike),
    lotsize: toInt(entry.lotsize, 1),
    tick_size: toNullableNumber(entry.tick_size),
    freeze_qty: toNullableNumber(entry.freeze_qty),
    is_cas_enabled: toBool(entry.is_cas_enabled),
    is_tradable_candidate: classified.isTradableCandidate,
    status: "pending",
    security_code: String(entry.security_code || entry.securityCode || "").trim() || null,
  };
}

const COLUMNS = [
  "token",
  "symbol",
  "name",
  "exch_seg",
  "instrumenttype",
  "asset_class",
  "series",
  "expiry",
  "strike",
  "lotsize",
  "tick_size",
  "freeze_qty",
  "is_cas_enabled",
  "is_tradable_candidate",
  "status",
  "security_code",
];

async function upsertBatch(client, rows) {
  if (!rows.length) return;

  const values = [];
  const tuples = rows.map((r, rowIdx) => {
    const offset = rowIdx * COLUMNS.length;
    values.push(
      r.token,
      r.symbol,
      r.name,
      r.exch_seg,
      r.instrumenttype,
      r.asset_class,
      r.series,
      r.expiry,
      r.strike,
      r.lotsize,
      r.tick_size,
      r.freeze_qty,
      r.is_cas_enabled,
      r.is_tradable_candidate,
      r.status,
      r.security_code,
    );
    const placeholders = COLUMNS.map((_, colIdx) => `$${offset + colIdx + 1}`).join(",");
    return `(${placeholders})`;
  });

  await client.query(
    `
      INSERT INTO rawstocks (${COLUMNS.join(", ")}, last_synced_at)
      VALUES ${tuples.map((t) => t.replace(/\)$/, ", NOW())")).join(",")}
      ON CONFLICT (exch_seg, token) WHERE token IS NOT NULL
      DO UPDATE SET
        symbol = EXCLUDED.symbol,
        name = EXCLUDED.name,
        instrumenttype = EXCLUDED.instrumenttype,
        asset_class = EXCLUDED.asset_class,
        series = EXCLUDED.series,
        expiry = EXCLUDED.expiry,
        strike = EXCLUDED.strike,
        lotsize = EXCLUDED.lotsize,
        tick_size = EXCLUDED.tick_size,
        freeze_qty = EXCLUDED.freeze_qty,
        is_cas_enabled = EXCLUDED.is_cas_enabled,
        is_tradable_candidate = EXCLUDED.is_tradable_candidate,
        security_code = EXCLUDED.security_code,
        status = CASE
          WHEN rawstocks.status IN ('approved', 'rejected') THEN rawstocks.status
          ELSE EXCLUDED.status
        END,
        last_synced_at = NOW()
    `,
    values,
  );
}

async function syncIndexMasterTokens(client) {
  await client.query(`
    INSERT INTO index_master (symbol, name, exchange, token, raw_stock_id, category)
    SELECT
      r.symbol,
      r.name,
      r.exch_seg,
      r.token,
      r.id,
      CASE
        WHEN upper(r.symbol) IN ('NIFTY 50', 'SENSEX') THEN 'BENCHMARK'
        WHEN upper(r.symbol) LIKE '%VIX%' THEN 'VOLATILITY'
        WHEN upper(r.symbol) ~ '(500|MIDCAP|SMALLCAP|100|200|NEXT 50)' THEN 'BROAD_MARKET'
        ELSE 'SECTORAL'
      END AS category
    FROM rawstocks r
    WHERE r.asset_class = 'INDEX'
      AND r.exch_seg IN ('NSE', 'BSE')
      AND r.token IS NOT NULL
    ON CONFLICT (exchange, symbol)
    DO UPDATE SET
      token = EXCLUDED.token,
      raw_stock_id = EXCLUDED.raw_stock_id,
      name = EXCLUDED.name,
      updated_at = NOW();
  `);

  // Also backfill seeded benchmark aliases where symbol case/formatting differs slightly (e.g. SENSEX vs Sensex)
  await client.query(`
    UPDATE index_master im
    SET
      token = r.token,
      raw_stock_id = r.id,
      updated_at = NOW()
    FROM rawstocks r
    WHERE r.asset_class = 'INDEX'
      AND r.exch_seg = im.exchange
      AND regexp_replace(upper(r.symbol), '[^A-Z0-9]+', '', 'g')
        = regexp_replace(upper(im.symbol), '[^A-Z0-9]+', '', 'g')
      AND (im.token IS NULL OR im.token <> r.token);
  `);
}

async function fetchScripMasterPayload() {
  let lastError = null;
  for (const url of Array.from(new Set(SCRIP_MASTER_URLS.filter(Boolean)))) {
    try {
      console.log(`Downloading ScripMaster from ${url} ...`);
      const response = await axios.get(url, {
        timeout: 120_000,
        maxContentLength: Infinity,
        maxBodyLength: Infinity,
        headers: {
          "User-Agent":
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
          Accept: "application/json, text/plain, */*",
        },
      });
      if (Array.isArray(response.data) && response.data.length > 0) {
        return response.data;
      }
      throw new Error(`Empty ScripMaster payload from ${url}`);
    } catch (err) {
      lastError = err;
      console.warn(`ScripMaster fetch failed for ${url}: ${err?.message || err}`);
    }
  }
  throw lastError || new Error("Unable to download Angel One ScripMaster");
}

async function insertRawStocks() {
  await dbReady;
  const rawEntries = await fetchScripMasterPayload();

  // Deduplicate by (exch_seg, token) so batch ON CONFLICT never touches the same key twice
  const deduped = new Map();
  let skippedInvalid = 0;

  for (const entry of rawEntries) {
    const normalized = normalizeRecord(entry);
    if (!normalized) {
      skippedInvalid += 1;
      continue;
    }
    deduped.set(`${normalized.exch_seg}:${normalized.token}`, normalized);
  }

  const rows = Array.from(deduped.values());
  console.log(
    `Fetched ${rawEntries.length} entries | unique=${rows.length} | skipped=${skippedInvalid} | batchSize=${BATCH_SIZE}`,
  );

  const client = await pool.connect();
  let processed = 0;

  try {
    for (let i = 0; i < rows.length; i += BATCH_SIZE) {
      const batch = rows.slice(i, i + BATCH_SIZE);
      await client.query("BEGIN");
      await upsertBatch(client, batch);
      await client.query("COMMIT");
      processed += batch.length;
      console.log(`Upserted ${processed} / ${rows.length} rawstocks`);
    }

    await syncIndexMasterTokens(client);
    console.log("Synced index_master tokens (SENSEX / NIFTY / VIX / sectoral indices).");
  } catch (err) {
    try {
      await client.query("ROLLBACK");
    } catch (_) {}
    throw err;
  } finally {
    client.release();
    await pool.end();
  }

  console.log("Raw stocks batched ingestion completed successfully.");
}

insertRawStocks().catch((err) => {
  console.error("Error inserting raw stocks:", err?.message || err);
  process.exit(1);
});
