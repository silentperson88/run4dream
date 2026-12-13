require("dotenv").config();
const fs = require("fs/promises");
const path = require("path");
const { pool, dbReady } = require("../config/db");
const { classifyScrip } = require("../utils/scripClassifier");

const RAW_DATA_DIR = path.resolve(__dirname, "../../rawData");
const BATCH_SIZE = Number(process.env.RAWSTOCKS_SEED_BATCH_SIZE || 2000);

const toInt = (value, fallback = 1) => {
  const n = Number(value);
  return Number.isFinite(n) ? Math.trunc(n) : fallback;
};

const toNullableNumber = (value) => {
  if (value === null || value === undefined || value === "") return null;
  const n = Number(value);
  return Number.isFinite(n) ? n : null;
};

const normalizeRecord = (record = {}) => {
  const token = String(record.token || "").trim() || null;
  const symbol = String(record.symbol || "").trim();
  const name = String(record.name || "").trim();
  const exchSeg = String(record.exch_seg || record.exchange || "").trim().toUpperCase();

  if (!symbol || !name || !exchSeg) return null;

  const instrumentType = String(record.instrumenttype ?? "").trim();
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
    is_tradable_candidate: classified.isTradableCandidate,
    lotsize: toInt(record.lotsize, 1),
    tick_size: toNullableNumber(record.tick_size),
    status: token ? "pending" : "missing_token",
    security_code: String(record.security_code || record.securityCode || "").trim() || null,
  };
};

const chunk = (arr, size) => {
  const out = [];
  for (let i = 0; i < arr.length; i += size) {
    out.push(arr.slice(i, i + size));
  }
  return out;
};

const UPSERT_COLUMNS = [
  "token",
  "symbol",
  "name",
  "exch_seg",
  "instrumenttype",
  "asset_class",
  "series",
  "is_tradable_candidate",
  "lotsize",
  "tick_size",
  "status",
  "security_code",
];

const upsertBatch = async (client, rows) => {
  if (!rows.length) return;

  const deduped = new Map();
  for (const r of rows) {
    if (r.token) deduped.set(`${r.exch_seg}:${r.token}`, r);
  }
  const uniqueRows = Array.from(deduped.values());
  if (!uniqueRows.length) return;

  const values = [];
  const tuples = uniqueRows.map((r, rowIdx) => {
    const offset = rowIdx * UPSERT_COLUMNS.length;
    values.push(
      r.token,
      r.symbol,
      r.name,
      r.exch_seg,
      r.instrumenttype,
      r.asset_class,
      r.series,
      r.is_tradable_candidate,
      r.lotsize,
      r.tick_size,
      r.status,
      r.security_code,
    );
    const placeholders = UPSERT_COLUMNS.map((_, idx) => `$${offset + idx + 1}`).join(",");
    return `(${placeholders})`;
  });

  await client.query(
    `
      INSERT INTO rawstocks (
        ${UPSERT_COLUMNS.join(", ")}, last_synced_at
      )
      VALUES ${tuples.map((t) => t.replace(/\)$/, ", NOW())")).join(",")}
      ON CONFLICT (exch_seg, token) WHERE token IS NOT NULL
      DO UPDATE SET
        symbol = EXCLUDED.symbol,
        name = EXCLUDED.name,
        instrumenttype = EXCLUDED.instrumenttype,
        asset_class = EXCLUDED.asset_class,
        series = EXCLUDED.series,
        is_tradable_candidate = EXCLUDED.is_tradable_candidate,
        lotsize = EXCLUDED.lotsize,
        tick_size = EXCLUDED.tick_size,
        status = CASE
          WHEN rawstocks.status IN ('approved', 'rejected') THEN rawstocks.status
          ELSE EXCLUDED.status
        END,
        security_code = EXCLUDED.security_code,
        last_synced_at = NOW()
    `,
    values,
  );
};

const readJsonFile = async (filePath) => {
  const text = await fs.readFile(filePath, "utf8");
  const parsed = JSON.parse(text);
  if (Array.isArray(parsed)) return parsed;
  if (parsed && typeof parsed === "object") return [parsed];
  return [];
};

async function seedFromRawDataFiles() {
  await dbReady;

  const files = (await fs.readdir(RAW_DATA_DIR))
    .filter((f) => f.toLowerCase().endsWith(".json"))
    .map((f) => path.join(RAW_DATA_DIR, f));

  if (!files.length) {
    throw new Error(`No JSON files found in ${RAW_DATA_DIR}`);
  }

  const client = await pool.connect();

  try {
    let totalProcessed = 0;

    for (const file of files) {
      const rows = await readJsonFile(file);
      const normalized = rows.map(normalizeRecord).filter(Boolean);

      if (!normalized.length) continue;

      const batches = chunk(normalized, BATCH_SIZE);

      for (const batch of batches) {
        await upsertBatch(client, batch);
        totalProcessed += batch.length;
        console.log(
          `Processed ${totalProcessed} rows (current file: ${path.basename(file)})`,
        );
      }
    }
    console.log(`Rawstocks seeded successfully: ${totalProcessed}`);
  } finally {
    client.release();
    await pool.end();
  }
}

seedFromRawDataFiles().catch((err) => {
  console.error("Raw data seed failed", err);
  process.exit(1);
});
