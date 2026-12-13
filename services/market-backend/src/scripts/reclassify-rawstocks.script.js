require("dotenv").config();
const fs = require("fs");
const path = require("path");
const { pool, dbReady } = require("../config/db");
const { classifyScrip } = require("../utils/scripClassifier");

const BSE_CSV_PATH = path.resolve(__dirname, "../../../../../BSE-NSE List/Equity.csv");
const BSE_EXCLUDED_GROUPS = new Set(["Z", "ZP", "ZY", "P", "R", "Y"]);

function parseCsvLine(line) {
  const out = [];
  let cur = "";
  let inQ = false;
  for (let i = 0; i < line.length; i += 1) {
    const ch = line[i];
    if (ch === '"') {
      inQ = !inQ;
      continue;
    }
    if (ch === "," && !inQ) {
      out.push(cur.trim());
      cur = "";
      continue;
    }
    cur += ch;
  }
  out.push(cur.trim());
  return out;
}

function loadBseMetaMap() {
  const map = new Map();
  if (!fs.existsSync(BSE_CSV_PATH)) {
    console.warn(`BSE Equity.csv not found at ${BSE_CSV_PATH}; skipping BSE CSV filter.`);
    return map;
  }
  const lines = fs.readFileSync(BSE_CSV_PATH, "utf8").split(/\r?\n/).filter(Boolean);
  for (let i = 1; i < lines.length; i += 1) {
    const c = parseCsvLine(lines[i]);
    const securityCode = String(c[0] || "").trim();
    if (!securityCode) continue;
    map.set(securityCode, {
      status: String(c[4] || "").trim(),
      group: String(c[5] || "").trim().toUpperCase(),
      isin: String(c[7] || "").trim(),
      instrument: String(c[8] || "").trim(),
    });
  }
  return map;
}

async function run() {
  await dbReady;
  const bseMap = loadBseMetaMap();
  console.log(`Loaded ${bseMap.size} rows from BSE Equity.csv`);

  const { rows } = await pool.query(`
    SELECT id, token, symbol, name, exch_seg, instrumenttype, status
    FROM rawstocks
    ORDER BY id ASC
  `);

  const batchSize = 2000;
  let updated = 0;
  let rejectedInactiveBse = 0;

  for (let i = 0; i < rows.length; i += batchSize) {
    const slice = rows.slice(i, i + batchSize);
    const ids = [];
    const assetClasses = [];
    const seriesArr = [];
    const tradables = [];
    const statuses = [];

    for (const r of slice) {
      const classified = classifyScrip({
        token: r.token,
        symbol: r.symbol,
        name: r.name,
        exchSeg: r.exch_seg,
        instrumentType: r.instrumenttype,
      });

      let isTradable = classified.isTradableCandidate;
      let nextStatus = r.status;

      if (r.exch_seg === "BSE" && r.token && bseMap.has(r.token)) {
        const meta = bseMap.get(r.token);
        const isBadStatus = meta.status && meta.status.toLowerCase() !== "active";
        const isPref = meta.instrument && meta.instrument.toLowerCase() !== "equity";
        const isBadGroup = BSE_EXCLUDED_GROUPS.has(meta.group);

        if (isBadStatus || isPref || isBadGroup) {
          isTradable = false;
          if (nextStatus !== "approved") {
            nextStatus = "rejected";
            rejectedInactiveBse += 1;
          }
        }
      }

      if (!isTradable && nextStatus === "rejected" && classified.assetClass !== "EQUITY") {
        // restore non-equity debt/index rows to pending cleanly
        nextStatus = "pending";
      }

      ids.push(Number(r.id));
      assetClasses.push(classified.assetClass);
      seriesArr.push(classified.series);
      tradables.push(isTradable);
      statuses.push(nextStatus);
    }

    await pool.query(
      `
        UPDATE rawstocks AS r
        SET
          asset_class = v.asset_class,
          series = v.series,
          is_tradable_candidate = v.is_tradable_candidate,
          status = v.status
        FROM unnest(
          $1::bigint[],
          $2::text[],
          $3::text[],
          $4::boolean[],
          $5::text[]
        ) AS v(id, asset_class, series, is_tradable_candidate, status)
        WHERE r.id = v.id
      `,
      [ids, assetClasses, seriesArr, tradables, statuses],
    );

    updated += slice.length;
    if (updated % 20_000 === 0 || updated === rows.length) {
      console.log(`Reclassified ${updated} / ${rows.length} rawstocks`);
    }
  }

  console.log(
    `Done! Reclassified=${updated}, auto-rejected BSE delisted/suspended/Z-group=${rejectedInactiveBse}`,
  );
}

run()
  .catch((err) => {
    console.error("reclassify-rawstocks failed:", err?.message || err);
    process.exitCode = 1;
  })
  .finally(async () => {
    try {
      await pool.end();
    } catch (_) {}
  });
