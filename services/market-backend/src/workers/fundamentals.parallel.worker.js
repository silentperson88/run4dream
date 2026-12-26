require("dotenv").config();
require("../config/db");

const { pool } = require("../config/db");
const stockFundamentalsService = require("../services/stockFundamental.service");
const activeStockService = require("../services/activestock.service");
const stockMasterService = require("../services/stockMaster.service");
const { launchChromium } = require("../utils/browserLauncher");
const {
  buildFallbackScreenerUrl,
  buildSecurityCodeScreenerUrl,
  getPrimarySnapshot,
  hasUsableFundamentals,
  validatePrimarySnapshot,
} = require("../services/fundamentalsScrape.service");
const { analyzeScreenerHtmlRendered } = require("../services/screenerHtmlRendered.service");
const { buildMappedFundamentals } = require("../services/fundamentalsMapper.service");
const { upsertOverview } = require("./fundamentals.overview.worker");
const { processCandidate: processQuarterlyCandidate } = require("./fundamentals.quarterly.worker");
const { processCandidate: processSplitCandidate } = require("./fundamentals.split.all.worker");

const FAST_CONCURRENCY = Math.max(
  1,
  Number(process.env.FUNDAMENTALS_PARALLELISM || 2),
);
const IDLE_DELAY_MS = Number(process.env.FUNDAMENTALS_IDLE_DELAY_MS || 10000);
const REFRESH_DAYS = Number(process.env.FUNDAMENTALS_REFRESH_DAYS || 30);
const CANDIDATE_LIMIT = Number(process.env.FUNDAMENTALS_QUEUE_BATCH || 200);

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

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
  masterId: readArg("master-id", "stock-id", "id"),
  token: readArg("token"),
  symbol: readArg("symbol"),
  mode: (readArg("mode") || "pending").toLowerCase(),
  tier: String(readArg("tier") || "CORE_EQUITY,SME_T2T_WATCH").toUpperCase(),
  limit: Math.max(0, Number(readArg("limit") || 0)),
  chunkSize: Math.max(10, Math.min(500, Number(readArg("chunk-size") || CANDIDATE_LIMIT || 200))),
  shards: Math.max(1, Number(readArg("shards") || 1)),
  shardIndex: Math.max(0, Number(readArg("shard-index") || 0)),
  drain: hasFlag("drain"),
  once: hasFlag("once", "single", "test"),
  force: hasFlag("force", "override"),
  onlyFetched: hasFlag("only-fetched"),
  concurrency: Math.max(1, Number(readArg("concurrency") || FAST_CONCURRENCY)),
  waitUntil: (readArg("wait-until") || "domcontentloaded").toLowerCase(),
};

runtime.hasExplicitTarget = Boolean(runtime.masterId || runtime.token || runtime.symbol);
runtime.singleMode = Boolean(runtime.hasExplicitTarget || runtime.once || runtime.limit > 0);

const processedMasterIds = new Set();

const getActiveStockId = async (masterId) => {
  if (!masterId) return null;
  const active = await activeStockService.getActiveStockByMasterId(masterId);
  return active?.id || null;
};

const upsertFundamentals = async (payload, data) => {
  const masterId = Number(payload.master_id);
  if (!masterId) return null;

  const existing = await stockFundamentalsService.getFullStockFundamentals(masterId);
  let activeStockId = existing?.active_stock_id || null;
  if (!activeStockId) {
    activeStockId = await getActiveStockId(masterId);
  }

  if (!activeStockId) {
    throw new Error("active_stock_id not found");
  }

  const mapped = buildMappedFundamentals(data);
  const updated = await stockFundamentalsService.upsertFundamentals({
    master_id: masterId,
    active_stock_id: activeStockId,
    company: mapped.company,
    company_info: mapped.company_info,
    summary: mapped.summary,
    peers: mapped.peers,
    tables: mapped.tables,
    other_details: mapped.other_details,
    documents: mapped.documents,
    raw_payload: mapped.raw_payload,
    last_updated_at: new Date(),
  });
  return updated;
};

const updateMasterFundamentalsStatus = async (masterId, payload = {}) => {
  if (!masterId) return null;
  const updatePayload = {
    screener_status: payload.screener_status || "PENDING",
  };
  try {
    return await stockMasterService.updateMasterStock(masterId, updatePayload);
  } catch (err) {
    return null;
  }
};

const tierPriority = (row) => {
  const tier = String(row?.universe_tier || "CORE_EQUITY").toUpperCase();
  if (tier === "CORE_EQUITY") return String(row?.exchange || "").toUpperCase() === "NSE" ? 0 : 1;
  if (tier === "SME_T2T_WATCH") return 2;
  return 3;
};

const isTierAllowedForScreener = (row) => {
  const tier = String(row?.universe_tier || "CORE_EQUITY").toUpperCase();
  if (tier === "EXCLUDED") return false;
  if (runtime.tier === "ALL") return true;
  const allowed = new Set(runtime.tier.split(",").map((s) => s.trim()).filter(Boolean));
  return allowed.has(tier);
};

const fetchCandidatesFromDb = async (_mode = "pending", limit = CANDIDATE_LIMIT) => {
  const masters = await stockMasterService.getAllMasterStocks();
  const candidates = masters
    .filter(
      (m) =>
        !processedMasterIds.has(String(m.id)) &&
        (runtime.shards <= 1 || Number(m.id) % runtime.shards === runtime.shardIndex) &&
        isTierAllowedForScreener(m) &&
        (!runtime.onlyFetched || String(m?.angelone_fetch_status || "").toLowerCase() === "fetched") &&
        (runtime.force ? m?.is_active === true : stockMasterService.canFetchScreener(m)),
    )
    .sort((a, b) => {
      const pa = tierPriority(a);
      const pb = tierPriority(b);
      if (pa !== pb) return pa - pb;
      return Number(a.id) - Number(b.id);
    });

  const sliced = candidates.slice(0, limit);
  const activeStocks = await activeStockService.getActiveStocksByMasterIds(
    sliced.map((m) => m.id),
  );
  const activeByMaster = new Map(
    activeStocks.map((a) => [String(a.master_id), String(a.id)]),
  );

  return sliced.map((m) => ({
    master_id: String(m.id),
    active_stock_id: activeByMaster.get(String(m.id)) || null,
    name: m.name || null,
    symbol: m.symbol || null,
    screener_url: m.screener_url || null,
    security_code: m.security_code || null,
  }));
};

const fetchSingleCandidate = async () => {
  let master = null;

  if (runtime.masterId) {
    master = await stockMasterService.getMasterStockById(runtime.masterId);
  } else if (runtime.token) {
    master = await stockMasterService.getMasterStockByToken(runtime.token);
  } else if (runtime.symbol) {
    master = await stockMasterService.getMasterStockBySymbol(runtime.symbol);
  }

  if (!master) {
    throw new Error(
      `Test stock not found for ${runtime.masterId ? `master_id=${runtime.masterId}` : runtime.token ? `token=${runtime.token}` : `symbol=${runtime.symbol}`}`,
    );
  }

  if (!runtime.force && !stockMasterService.canFetchScreener(master)) {
    if (!master?.is_active) {
      throw new Error("Inactive stock cannot be fetched");
    }
    if (String(master?.screener_status || "PENDING").toUpperCase() === "VALID") {
      throw new Error(`Screener status is ${String(master?.screener_status || "PENDING").toUpperCase()}`);
    }
    throw new Error("Stock is not eligible for screener fetch");
  }

  const active = await activeStockService.getActiveStockByMasterId(master.id);
  return [
    {
      master_id: String(master.id),
      active_stock_id: active?.id ? String(active.id) : null,
      name: master.name || null,
      symbol: master.symbol || null,
      screener_url: master.screener_url || null,
      security_code: master.security_code || null,
    },
  ];
};

const scrapeCandidateUrl = async (url, browser) => {
  if (!url) {
    throw new Error("Missing screener_url");
  }

  const data = await analyzeScreenerHtmlRendered(url, {
    browser,
    waitUntil: runtime.waitUntil,
  });
  const snapshot = getPrimarySnapshot(data);
  const validation = validatePrimarySnapshot(snapshot);
  if (!validation.valid || !hasUsableFundamentals(data)) {
    const error = new Error(
      `Primary fundamentals missing on ${url} (${validation.failedFields.join(", ")})`,
    );
    error.failedFields = validation.failedFields;
    error.selectedUrl = url;
    throw error;
  }

  return data;
};

const processCandidate = async (payload, browser, position, total, stats) => {
  const masterId = Number(payload.master_id);
  const master =
    Number.isFinite(masterId) && masterId > 0
      ? await stockMasterService.getMasterStockById(masterId)
      : null;
  const label =
    master?.name ||
    payload?.name ||
    master?.symbol ||
    payload?.symbol ||
    `master_id=${payload?.master_id || "unknown"}`;
  const screenerUrl = master?.screener_url || payload?.screener_url || "";
  const rawSecurityCode = master?.security_code || payload?.security_code || "";
  const securityCode = master?.is_active && String(rawSecurityCode || "").trim() ? rawSecurityCode : "";
  const isFailed = String(master?.screener_status || "PENDING").toUpperCase() === "FAILED";

  console.log(
    `[fundamentals-fast] In progress ${position}/${total}: ${label} | mode=${runtime.mode} | browser=${browser?._guid ? "pooled" : "shared"}`,
  );

  try {
    let data = null;
    let selectedUrl = screenerUrl;
    let fallbackUsed = false;

    const primaryUrl = screenerUrl;
    const fallbackUrl = buildFallbackScreenerUrl(primaryUrl);
    const securityCodeUrl = buildSecurityCodeScreenerUrl(securityCode);

    if (isFailed) {
      if (!securityCodeUrl) {
        const error = new Error("Failed stock has no usable security code");
        error.failedFields = [];
        throw error;
      }
      data = await scrapeCandidateUrl(securityCodeUrl, browser);
      selectedUrl = securityCodeUrl;
      fallbackUsed = true;
    } else {
      try {
        data = await scrapeCandidateUrl(primaryUrl, browser);
      } catch (primaryErr) {
        if (fallbackUrl) {
          try {
            data = await scrapeCandidateUrl(fallbackUrl, browser);
            selectedUrl = fallbackUrl;
            fallbackUsed = true;
          } catch (fallbackErr) {
            if (securityCodeUrl) {
              try {
                data = await scrapeCandidateUrl(securityCodeUrl, browser);
                selectedUrl = securityCodeUrl;
                fallbackUsed = true;
              } catch (securityErr) {
                const error = new Error("All screener steps failed");
                error.failedFields = securityErr?.failedFields || fallbackErr?.failedFields || primaryErr?.failedFields || [];
                throw error;
              }
            } else {
              const error = new Error("All screener steps failed");
              error.failedFields = fallbackErr?.failedFields || primaryErr?.failedFields || [];
              throw error;
            }
          }
        } else if (securityCodeUrl) {
          try {
            data = await scrapeCandidateUrl(securityCodeUrl, browser);
            selectedUrl = securityCodeUrl;
            fallbackUsed = true;
          } catch (securityErr) {
            const error = new Error("All screener steps failed");
            error.failedFields = securityErr?.failedFields || primaryErr?.failedFields || [];
            throw error;
          }
        } else {
          const error = new Error("All screener steps failed");
          error.failedFields = primaryErr?.failedFields || [];
          throw error;
        }
      }
    }

    const savedSnapshot = await upsertFundamentals(payload, data);
    if (master && savedSnapshot) {
      await upsertOverview(savedSnapshot, master);
      await processQuarterlyCandidate(master, savedSnapshot);
      await processSplitCandidate(master, savedSnapshot);
    }

    if (masterId && fallbackUsed && selectedUrl && selectedUrl !== screenerUrl) {
      await stockMasterService.updateMasterStock(masterId, {
        screener_url: selectedUrl,
      });
      console.log(
        `[fundamentals-fast] Updated screener_url for ${label} => ${selectedUrl}`,
      );
    }

    await updateMasterFundamentalsStatus(masterId, {
      screener_status: "VALID",
    });

    if (stats) stats.done += 1;
    return { ok: true, label };
  } catch (err) {
    const failedFields = Array.isArray(err?.failedFields) ? err.failedFields : null;
    await updateMasterFundamentalsStatus(masterId, {
      screener_status: "FAILED_NO_RETRY",
    });
    if (stats) stats.failed += 1;
    console.error(
      `[fundamentals-fast] Failed ${position}/${total}: ${label} | done=${stats?.done || 0}, failed=${stats?.failed || 0} | error=${
        err?.message || err
      }`,
    );
    return { ok: false, label, error: err };
  }
};

const createBrowserPool = async (size) => {
  const browsers = [];
  for (let i = 0; i < size; i += 1) {
    browsers.push(await launchChromium());
  }
  return browsers;
};

const runBatchOnce = async () => {
  const stats = { done: 0, failed: 0 };
  const candidates = runtime.hasExplicitTarget
    ? await fetchSingleCandidate()
    : await fetchCandidatesFromDb(
        runtime.mode,
        runtime.limit > 0 ? runtime.limit : runtime.once ? 1 : runtime.chunkSize,
      );

  if (!candidates.length) {
    if (runtime.singleMode) {
      console.log("[fundamentals-fast] No matching stock found for single-run mode");
      return false;
    }
    return false;
  }

  const browsers = await createBrowserPool(
    Math.min(runtime.concurrency, Math.max(1, candidates.length)),
  );

  console.log(
    `[fundamentals-fast] Candidates=${candidates.length}, browsers=${browsers.length}, mode=${runtime.mode}`,
  );

  let nextIndex = 0;
  const workers = browsers.map(async (browser) => {
    while (true) {
      const currentIndex = nextIndex;
      nextIndex += 1;
      if (currentIndex >= candidates.length) break;
      const payload = candidates[currentIndex];
      await processCandidate(
        payload,
        browser,
        currentIndex + 1,
        candidates.length,
        stats,
      );
      if (payload?.master_id) {
        processedMasterIds.add(String(payload.master_id));
      }
    }
  });

  try {
    await Promise.all(workers);
  } finally {
    await Promise.all(
      browsers.map((browser) => browser.close().catch(() => {})),
    );
  }

  console.log(
    `[fundamentals-fast] Batch complete | done=${stats.done}, failed=${stats.failed}`,
  );
  return true;
};

const runWorker = async () => {
  console.log("Fundamentals fast worker started (parallel browser mode)");

  while (true) {
    const didWork = await runBatchOnce();
    if (runtime.singleMode) {
      return;
    }

    if (!didWork) {
      if (runtime.drain) {
        console.log("[fundamentals-fast] Drain complete: no pending candidates left.");
        return;
      }
      await sleep(IDLE_DELAY_MS);
      continue;
    }
  }
};

runWorker()
  .catch((err) => {
    console.error("Fundamentals fast worker crashed", err);
    process.exitCode = 1;
  })
  .finally(async () => {
    await pool.end().catch(() => {});
    if (runtime.singleMode || runtime.drain) {
      process.exit(process.exitCode || 0);
    }
  });
