require("dotenv").config();
const fs = require("fs");
const path = require("path");
const { pool, dbReady } = require("../config/db");
const { extractSeriesAndBase, isEtfScrip } = require("../utils/scripClassifier");

const NSE_CSV_PATH = path.resolve(__dirname, "../../../../../BSE-NSE List/EQUITY_L.csv");
const BSE_CSV_PATH = path.resolve(__dirname, "../../../../../BSE-NSE List/Equity.csv");

const CORE_BSE_GROUPS = new Set(["A", "B"]);
const EXCLUDED_BSE_GROUPS = new Set(["Z", "ZP", "ZY", "P", "R", "Y"]);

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

function parseNseListingDate(raw) {
  // e.g. 06-OCT-2008
  const m = String(raw || "").trim().match(/^(\d{2})-([A-Z]{3})-(\d{4})$/i);
  if (!m) return null;
  const months = {
    JAN: "01", FEB: "02", MAR: "03", APR: "04", MAY: "05", JUN: "06",
    JUL: "07", AUG: "08", SEP: "09", OCT: "10", NOV: "11", DEC: "12",
  };
  const mm = months[m[2].toUpperCase()];
  if (!mm) return null;
  return `${m[3]}-${mm}-${m[1]}`;
}

function loadNseMap() {
  const bySymbol = new Map();
  if (!fs.existsSync(NSE_CSV_PATH)) return bySymbol;
  const lines = fs.readFileSync(NSE_CSV_PATH, "utf8").split(/\r?\n/).filter(Boolean);
  for (let i = 1; i < lines.length; i += 1) {
    const c = parseCsvLine(lines[i]);
    const symbol = String(c[0] || "").trim().toUpperCase();
    if (!symbol) continue;
    bySymbol.set(symbol, {
      name: String(c[1] || "").trim(),
      series: String(c[2] || "").trim().toUpperCase(),
      listingDate: parseNseListingDate(c[3]),
      isin: String(c[6] || "").trim().toUpperCase(),
    });
  }
  return bySymbol;
}

function loadBseMaps() {
  const byCode = new Map();
  const byIsin = new Map();
  const byId = new Map();
  if (!fs.existsSync(BSE_CSV_PATH)) return { byCode, byIsin, byId };
  const lines = fs.readFileSync(BSE_CSV_PATH, "utf8").split(/\r?\n/).filter(Boolean);
  for (let i = 1; i < lines.length; i += 1) {
    const c = parseCsvLine(lines[i]);
    const code = String(c[0] || "").trim();
    const secId = String(c[2] || "").trim().toUpperCase();
    const status = String(c[4] || "").trim();
    const group = String(c[5] || "").trim().toUpperCase();
    const isin = String(c[7] || "").trim().toUpperCase();
    const inst = String(c[8] || "").trim();
    if (!code) continue;
    const entry = { code, secId, status, group, isin: isin && isin !== "NA" ? isin : null, inst };
    byCode.set(code, entry);
    if (entry.isin && entry.status.toLowerCase() === "active") {
      byIsin.set(entry.isin, entry);
    }
    if (secId && entry.status.toLowerCase() === "active") {
      byId.set(secId, entry);
    }
  }
  return { byCode, byIsin, byId };
}

async function enrichUniverse(db = pool) {
  const nseMap = loadNseMap();
  const { byCode: bseByCode, byIsin: bseByIsin, byId: bseById } = loadBseMaps();

  const { rows: masters } = await db.query(`
    SELECT sm.id, sm.symbol, sm.exchange, sm.name, sm.token, sm.is_active,
           sm.eod_history_status,
           sfo.market_cap AS overview_market_cap
    FROM stock_master sm
    LEFT JOIN stock_fundamental_overview sfo ON sfo.master_id = sm.id
    ORDER BY sm.id ASC
  `);

  const batchSize = 1000;
  let enriched = 0;

  for (let i = 0; i < masters.length; i += batchSize) {
    const slice = masters.slice(i, i + batchSize);
    const ids = [];
    const isins = [];
    const bseCodes = [];
    const listingDates = [];
    const bseGroups = [];
    const exchStatuses = [];
    const tiers = [];
    const etfs = [];
    const capCats = [];
    const capCrs = [];
    const algoFlags = [];
    const activeFlags = [];

    for (const m of slice) {
      const { series, baseSymbol } = extractSeriesAndBase(m.symbol, m.exchange);
      const etf = isEtfScrip(m.symbol, m.name, series);

      let isin = null;
      let bseCode = m.exchange === "BSE" ? m.token : null;
      let listingDate = null;
      let bseGroup = null;
      let exchangeStatus = "ACTIVE";
      let isActive = Boolean(m.is_active);
      let universeTier = "CORE_EQUITY";
      let isAlgoTradable = false;

      if (m.exchange === "NSE") {
        const nseMeta = nseMap.get(baseSymbol) || nseMap.get(m.symbol.toUpperCase());
        if (nseMeta) {
          isin = nseMeta.isin || null;
          listingDate = nseMeta.listingDate || null;
        }
        const bseMatch = (isin && bseByIsin.get(isin)) || bseById.get(baseSymbol);
        if (bseMatch) {
          bseCode = bseMatch.code;
          bseGroup = bseMatch.group;
        }

        if (/NSETEST/i.test(m.symbol)) {
          exchangeStatus = "EXCLUDED";
          universeTier = "EXCLUDED";
          isActive = false;
          isAlgoTradable = false;
        } else if (etf) {
          universeTier = "ETF";
          isAlgoTradable = false;
        } else if (series === "EQ") {
          universeTier = "CORE_EQUITY";
          isAlgoTradable = isActive;
        } else if (series === "BE" || series === "SM" || series === "ST") {
          universeTier = "SME_T2T_WATCH";
          isAlgoTradable = false;
        } else {
          universeTier = "EXCLUDED";
          isActive = false;
          isAlgoTradable = false;
        }
      } else {
        // BSE
        const bseMeta = (m.token && bseByCode.get(m.token)) || bseById.get(baseSymbol);
        if (bseMeta) {
          bseCode = bseMeta.code;
          isin = bseMeta.isin;
          bseGroup = bseMeta.group;
          if (bseMeta.status.toLowerCase() === "delisted") {
            exchangeStatus = "DELISTED";
            isActive = false;
            universeTier = "EXCLUDED";
          } else if (bseMeta.status.toLowerCase() === "suspended") {
            exchangeStatus = "SUSPENDED";
            isActive = false;
            universeTier = "EXCLUDED";
          } else if (EXCLUDED_BSE_GROUPS.has(bseMeta.group) || bseMeta.inst !== "Equity") {
            exchangeStatus = "RESTRICTED";
            isActive = false;
            universeTier = "EXCLUDED";
          } else if (etf) {
            universeTier = "ETF";
          } else if (CORE_BSE_GROUPS.has(bseMeta.group)) {
            universeTier = "CORE_EQUITY";
            isAlgoTradable = isActive;
          } else {
            universeTier = "SME_T2T_WATCH";
            isAlgoTradable = false;
          }
        } else if (/^[0-9]{2}[A-Z]{2,5}$/i.test(m.symbol)) {
          exchangeStatus = "EXCLUDED";
          universeTier = "EXCLUDED";
          isActive = false;
          isAlgoTradable = false;
        } else if (etf) {
          universeTier = "ETF";
        } else {
          universeTier = "SME_T2T_WATCH";
        }
      }

      let marketCapCr = null;
      let marketCapCategory = "UNKNOWN";
      if (m.overview_market_cap !== null && m.overview_market_cap !== undefined) {
        const mc = Number(m.overview_market_cap);
        if (Number.isFinite(mc) && mc > 0) {
          marketCapCr = mc;
          if (mc >= 20000) marketCapCategory = "LARGE_CAP";
          else if (mc >= 5000) marketCapCategory = "MID_CAP";
          else if (mc >= 500) marketCapCategory = "SMALL_CAP";
          else marketCapCategory = "MICRO_CAP";
        }
      }

      if (String(m.eod_history_status || "").toUpperCase() === "NO_EOD_DATA") {
        exchangeStatus = "NO_EOD_DATA";
        universeTier = "EXCLUDED";
        isActive = false;
        isAlgoTradable = false;
      }

      ids.push(Number(m.id));
      isins.push(isin);
      bseCodes.push(bseCode);
      listingDates.push(listingDate);
      bseGroups.push(bseGroup);
      exchStatuses.push(exchangeStatus);
      tiers.push(universeTier);
      etfs.push(etf);
      capCats.push(marketCapCategory);
      capCrs.push(marketCapCr);
      algoFlags.push(isAlgoTradable);
      activeFlags.push(isActive);
    }

    await db.query(
      `
        UPDATE stock_master AS sm
        SET
          isin = COALESCE(v.isin, sm.isin),
          bse_scrip_code = COALESCE(v.bse_scrip_code, sm.bse_scrip_code),
          security_code = COALESCE(v.bse_scrip_code, sm.security_code),
          listing_date = COALESCE(v.listing_date, sm.listing_date),
          bse_group = COALESCE(v.bse_group, sm.bse_group),
          exchange_status = v.exchange_status,
          universe_tier = v.universe_tier,
          is_etf = v.is_etf,
          market_cap_category = v.market_cap_category,
          market_cap_cr = v.market_cap_cr,
          is_algo_tradable = v.is_algo_tradable,
          is_active = v.is_active,
          updated_at = NOW()
        FROM unnest(
          $1::bigint[],
          $2::text[],
          $3::text[],
          $4::date[],
          $5::text[],
          $6::text[],
          $7::text[],
          $8::boolean[],
          $9::text[],
          $10::numeric[],
          $11::boolean[],
          $12::boolean[]
        ) AS v(
          id, isin, bse_scrip_code, listing_date, bse_group,
          exchange_status, universe_tier, is_etf, market_cap_category,
          market_cap_cr, is_algo_tradable, is_active
        )
        WHERE sm.id = v.id
      `,
      [
        ids,
        isins,
        bseCodes,
        listingDates,
        bseGroups,
        exchStatuses,
        tiers,
        etfs,
        capCats,
        capCrs,
        algoFlags,
        activeFlags,
      ],
    );

    // Sync active_stock.is_active with stock_master.is_active
    await db.query(
      `
        UPDATE active_stock AS a
        SET is_active = sm.is_active
        FROM stock_master sm
        WHERE a.master_id = sm.id
          AND sm.id = ANY($1::bigint[])
          AND a.is_active IS DISTINCT FROM sm.is_active
      `,
      [ids],
    );

    enriched += slice.length;
  }

  return { enriched };
}

if (require.main === module) {
  dbReady
    .then(() => enrichUniverse(pool))
    .then((res) => console.log("Universe enrichment completed:", res))
    .catch((err) => {
      console.error("Universe enrichment failed:", err?.message || err);
      process.exitCode = 1;
    })
    .finally(async () => {
      try {
        await pool.end();
      } catch (_) {}
    });
}

module.exports = { enrichUniverse };
