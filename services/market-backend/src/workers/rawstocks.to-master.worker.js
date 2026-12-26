require("dotenv").config();
require("../config/db");

const { pool, dbReady } = require("../config/db");
const { withTransaction } = require("../repositories/tx");
const rawstocksRepo = require("../repositories/rawstocks.repository");
const stockMasterRepo = require("../repositories/stockMaster.repository");
const activeStocksRepo = require("../repositories/activeStocks.repository");
const stockMasterService = require("../services/stockMaster.service");
const activeStockService = require("../services/activestock.service");
const stockFundamentalsService = require("../services/stockFundamental.service");
const { enrichUniverse } = require("../scripts/enrich-universe.script");
const { extractSeriesAndBase, isEtfScrip, isBseMfPlanSymbol } = require("../utils/scripClassifier");
const { CORE_BSE_GROUPS, EXCLUDED_BSE_GROUPS, loadNseMap, loadBseMaps } = require("../utils/exchangeLists.util");

const BATCH_SIZE = Math.max(1, Number(process.env.RAWSTOCKS_TO_MASTER_BATCH_SIZE || 500));

const argv = process.argv.slice(2);
const readArg = (...names) => {
  for (const name of names) {
    const prefix = `--${name}=`;
    const hit = argv.find((arg) => arg.startsWith(prefix));
    if (hit) return hit.slice(prefix.length);
  }
  return null;
};
const hasFlag = (...names) =>
  names.some(
    (name) => argv.includes(`--${name}`) || argv.includes(`--${name}=true`),
  );

const runtime = {
  rawStockId: readArg("rawstock-id", "id"),
  token: readArg("token"),
  symbol: readArg("symbol"),
  coreOnly: hasFlag("core-only", "must-use"),
  includeEtfs: hasFlag("include-etfs"),
  dryRun: hasFlag("dry-run"),
  once: hasFlag("once", "single", "test"),
};

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

const ELIGIBLE_CORE_RAWSTOCKS_SQL = `
  SELECT
    id, token, symbol, name, exch_seg, instrumenttype, asset_class, series, lotsize, tick_size, status, security_code
  FROM public.rawstocks
  WHERE
    status = 'pending'
    AND asset_class = 'EQUITY'
    AND is_tradable_candidate = TRUE
    AND (
      (exch_seg = 'NSE' AND series = 'EQ')
      OR
      (exch_seg = 'BSE')
    )
  ORDER BY symbol ASC
`;

const ELIGIBLE_RAWSTOCKS_SQL = `
  SELECT
    id, token, symbol, name, exch_seg, instrumenttype, asset_class, series, lotsize, tick_size, status, security_code
  FROM public.rawstocks
  WHERE
    status = 'pending'
    AND asset_class = 'EQUITY'
    AND is_tradable_candidate = TRUE
    AND (
      (exch_seg = 'NSE' AND series IN ('EQ', 'BE', 'SM', 'ST'))
      OR
      (exch_seg = 'BSE'
        AND name NOT IN (
          SELECT name FROM public.rawstocks
          WHERE exch_seg = 'NSE'
            AND asset_class = 'EQUITY'
            AND is_tradable_candidate = TRUE
            AND series IN ('EQ', 'BE', 'SM', 'ST')
        ))
    )
  ORDER BY symbol ASC
`;

const buildScreenerUrl = (rawStock) =>
  `https://www.screener.in/company/${encodeURIComponent(rawStock.name)}/consolidated/`;

const normalizeToken = (value) => String(value ?? "").trim();

const filterCoreOnlyRows = async (rows) => {
  const nseMap = loadNseMap();
  const { byCode: bseByCode, byId: bseById } = loadBseMaps();

  const { rows: allNseEqRows } = await pool.query(`
    SELECT symbol, name
    FROM public.rawstocks
    WHERE exch_seg = 'NSE'
      AND asset_class = 'EQUITY'
      AND series = 'EQ'
  `);

  const nseIsins = new Set();
  const nseBaseSymbols = new Set();
  const nseNames = new Set();

  for (const row of allNseEqRows) {
    const { series, baseSymbol } = extractSeriesAndBase(row.symbol, "NSE");
    if (series !== "EQ") continue;
    nseBaseSymbols.add(baseSymbol);
    nseNames.add(String(row.name || "").trim().toUpperCase());
    const nseMeta = nseMap.get(baseSymbol);
    if (nseMeta?.isin) nseIsins.add(nseMeta.isin);
  }

  return rows.filter((row) => {
    const exch = String(row.exch_seg || "").toUpperCase();
    const { series, baseSymbol } = extractSeriesAndBase(row.symbol, exch);
    if (/NSETEST/i.test(row.symbol) || /NSETEST/i.test(row.name)) return false;

    const etf = isEtfScrip(row.symbol, row.name, series);
    if (etf && !runtime.includeEtfs) return false;

    if (exch === "NSE") {
      return series === "EQ";
    }

    if (exch === "BSE") {
      const bseMeta = (row.token && bseByCode.get(String(row.token).trim())) || bseById.get(baseSymbol) || null;
      if (!bseMeta) return false;
      if (String(bseMeta.status || "").toLowerCase() !== "active") return false;
      if (String(bseMeta.inst || "").toLowerCase() !== "equity") return false;
      if (EXCLUDED_BSE_GROUPS.has(bseMeta.group)) return false;
      if (!CORE_BSE_GROUPS.has(bseMeta.group)) return false;
      if (isBseMfPlanSymbol(row.symbol, bseMeta)) return false;

      // Deduplicate against NSE equities by ISIN, base symbol, and normalized name
      if (bseMeta.isin && nseIsins.has(bseMeta.isin)) return false;
      if (nseBaseSymbols.has(baseSymbol)) return false;
      if (nseNames.has(String(row.name || "").trim().toUpperCase())) return false;
      return true;
    }

    return false;
  });
};

const fetchEligibleRawStocks = async () => {
  if (runtime.rawStockId || runtime.token || runtime.symbol) {
    const clauses = [];
    const values = [];
    if (runtime.rawStockId) {
      values.push(Number(runtime.rawStockId));
      clauses.push(`id = $${values.length}`);
    } else if (runtime.token) {
      values.push(normalizeToken(runtime.token));
      clauses.push(`token = $${values.length}`);
    } else if (runtime.symbol) {
      values.push(String(runtime.symbol).trim());
      clauses.push(`symbol = $${values.length}`);
    }

    const { rows } = await pool.query(
      `
        SELECT
          id, token, symbol, name, exch_seg, instrumenttype, lotsize, tick_size, status, security_code
        FROM public.rawstocks
        WHERE ${clauses.join(" AND ")}
        LIMIT 1
      `,
      values,
    );
    return rows;
  }

  if (runtime.coreOnly) {
    const { rows } = await pool.query(ELIGIBLE_CORE_RAWSTOCKS_SQL);
    return await filterCoreOnlyRows(rows);
  }
  const { rows } = await pool.query(ELIGIBLE_RAWSTOCKS_SQL);
  return rows;
};

const ensureMasterGraph = async (rawStock, client) => {
  const body = {
    token: rawStock.token,
    symbol: rawStock.symbol,
    name: rawStock.name,
    exchange: rawStock.exch_seg || rawStock.exchange,
    instrumenttype: rawStock.instrumenttype,
    lotsize: rawStock.lotsize,
    tick_size: rawStock.tick_size,
    raw_stock_id: rawStock.id,
    screener_status: "PENDING",
    screener_url: buildScreenerUrl(rawStock),
    security_code: rawStock.security_code,
  };

  let masterStock = await stockMasterRepo.getByToken(body.token, client);
  let created = false;

  if (!masterStock) {
    masterStock = await stockMasterService.createMasterStock(body, client);
    created = true;
  }

  let activeStock = await activeStocksRepo.getByMasterId(masterStock.id, client);
  if (!activeStock) {
    activeStock = await activeStockService.addStock(
      {
        ...body,
        master_id: masterStock.id,
      },
      client,
    );
  }

  const fundamentals = await stockFundamentalsService.getFullStockFundamentals(
    masterStock.id,
  );
  if (!fundamentals) {
    await stockFundamentalsService.createEntry(masterStock.id, activeStock.id, client);
  } else if (Number(fundamentals.active_stock_id) !== Number(activeStock.id)) {
    await stockFundamentalsService.linkActiveStockId(masterStock.id, activeStock.id, client);
  }

  await rawstocksRepo.updateById(rawStock.id, { status: "approved" }, client);

  return {
    created,
    masterStock,
    activeStock,
  };
};

const processOne = async (rawStock, index, total) => {
  const label = `${rawStock.symbol} | ${rawStock.name}`;
  console.log(`[rawstocks->master] ${index}/${total} start: ${label}`);

  try {
    const result = await withTransaction(async (client) => ensureMasterGraph(rawStock, client));
    console.log(
      `[rawstocks->master] ${index}/${total} done: ${label} | ${result.created ? "created" : "exists"}`,
    );
    return { ok: true, ...result };
  } catch (err) {
    console.error(
      `[rawstocks->master] ${index}/${total} failed: ${label} | error=${err?.message || err}`,
    );
    return { ok: false, error: err };
  }
};

const run = async () => {
  await dbReady;
  console.log("Starting rawstocks -> master worker");
  console.log(
    `Batch size hint=${BATCH_SIZE} | coreOnly=${runtime.coreOnly} | includeEtfs=${runtime.includeEtfs} | dryRun=${runtime.dryRun}`,
  );

  const rows = await fetchEligibleRawStocks();
  if (!rows.length) {
    console.log("No eligible rawstocks found for master import.");
    return;
  }

  const byEx = rows.reduce((acc, r) => {
    const ex = String(r.exch_seg || "").toUpperCase();
    acc[ex] = (acc[ex] || 0) + 1;
    return acc;
  }, {});
  const total = runtime.once ? Math.min(1, rows.length) : rows.length;
  console.log(`Eligible rawstocks found: ${rows.length}`, byEx);

  if (runtime.dryRun) {
    console.log(
      `[rawstocks->master] DRY RUN — sample first 10:`,
      rows.slice(0, 10).map((r) => `${r.exch_seg}:${r.symbol}(${r.token})`),
    );
    return;
  }

  const targetRows = runtime.once ? rows.slice(0, 1) : rows;
  let created = 0;
  let skipped = 0;
  let failed = 0;

  for (let i = 0; i < targetRows.length; i += 1) {
    const result = await processOne(targetRows[i], i + 1, total);
    if (result.ok) {
      if (result.created) created += 1;
      else skipped += 1;
    } else {
      failed += 1;
    }

    if (!runtime.once && i < targetRows.length - 1 && (i + 1) % 250 === 0) {
      await sleep(10);
    }
  }

  console.log("Enriching stock_master universe tiers, ISINs, BSE groups & cap categories...");
  const enrichRes = await enrichUniverse(pool);
  console.log(
    `[rawstocks->master] complete | created=${created} skipped=${skipped} failed=${failed} enriched=${enrichRes.enriched}`,
  );
};

run()
  .catch((err) => {
    console.error("rawstocks -> master worker crashed", err);
    process.exitCode = 1;
  })
  .finally(async () => {
    try {
      await pool.end();
    } catch (_) {}
    process.exit(process.exitCode || 0);
  });
