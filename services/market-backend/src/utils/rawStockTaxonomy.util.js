const CASH_EXCHANGES = new Set(["NSE", "BSE"]);

const TAXONOMY_MAP = {
  "NSE:EQUITY": {
    section: "cash",
    importance: "MUST_USE",
    importanceLabel: "Must Use",
    targetTable: "stock_master / active_stock",
    description: "Main NSE cash equity universe (-EQ core, plus -BE/-SM/-ST watch and non-tradable -BZ).",
  },
  "NSE:INDEX": {
    section: "cash",
    importance: "MUST_USE",
    importanceLabel: "Must Use",
    targetTable: "index_master / index_eod",
    description: "NSE spot market indices (Nifty 50, India VIX, sectoral) used for benchmarks and charts.",
  },
  "BSE:EQUITY": {
    section: "cash",
    importance: "MUST_USE",
    importanceLabel: "Must Use (BSE-only)",
    targetTable: "stock_master / active_stock",
    description: "BSE cash equities. Dual-listed NSE matches and delisted/Z-group rows are excluded; keep BSE-only Group A/B.",
  },
  "BSE:INDEX": {
    section: "cash",
    importance: "MUST_USE",
    importanceLabel: "Must Use",
    targetTable: "index_master / index_eod",
    description: "BSE spot indices (SENSEX, BANKEX, sectoral) used as market benchmarks.",
  },
  "NSE:MF_ETF": {
    section: "cash",
    importance: "LATER",
    importanceLabel: "Later / Skip",
    targetTable: "rawstocks only",
    description: "Listed mutual fund units (-MF). Low priority for cash stock trading.",
  },
  "BSE:MF_ETF": {
    section: "cash",
    importance: "CLEANUP",
    importanceLabel: "Cleanup / Skip",
    targetTable: "rawstocks only",
    description: "Mostly BSE mutual fund segregated plan codes (INF ISINs like 08MPD/08QPD). Excluded from CORE_EQUITY.",
  },
  "NSE:REIT_INVIT": {
    section: "cash",
    importance: "LATER",
    importanceLabel: "Later",
    targetTable: "rawstocks only",
    description: "Real Estate & Infrastructure Investment Trusts (-IV/-RR). Yield instruments, not regular stocks.",
  },
  "NSE:DEBT_BOND": {
    section: "cash",
    importance: "IGNORE",
    importanceLabel: "Ignore",
    targetTable: "rawstocks only",
    description: "Corporate NCDs, State Gov Loans (-SG), G-Secs (-GS), T-Bills (-TB), and Sovereign Gold Bonds (-GB).",
  },
  "BSE:DEBT_BOND": {
    section: "cash",
    importance: "IGNORE",
    importanceLabel: "Ignore",
    targetTable: "rawstocks only",
    description: "BSE corporate NCDs, government securities, and T-Bills (fixed income, not equities).",
  },
  "NSE:OTHER": {
    section: "cash",
    importance: "IGNORE",
    importanceLabel: "Ignore",
    targetTable: "rawstocks only",
    description: "Test symbols (NSETEST), misc debt series (-SF/-NA..-NS), and partly-paid shares.",
  },
  "BSE:RIGHTS": {
    section: "cash",
    importance: "IGNORE",
    importanceLabel: "Ignore",
    targetTable: "rawstocks only",
    description: "Temporary rights entitlements (-RE) that expire quickly.",
  },
  "NFO:FNO": {
    section: "derivatives",
    importance: "IGNORE",
    importanceLabel: "Ignore (for now)",
    targetTable: "rawstocks only",
    description: "NSE stock Futures & Options contracts with expiry dates.",
  },
  "NFO:INDEX": {
    section: "derivatives",
    importance: "IGNORE",
    importanceLabel: "Ignore (for now)",
    targetTable: "rawstocks only",
    description: "NSE index Futures & Options (not spot indices).",
  },
  "NFO:OTHER": {
    section: "derivatives",
    importance: "IGNORE",
    importanceLabel: "Ignore",
    targetTable: "rawstocks only",
    description: "NSE F&O test contracts.",
  },
  "BFO:FNO": {
    section: "derivatives",
    importance: "IGNORE",
    importanceLabel: "Ignore (for now)",
    targetTable: "rawstocks only",
    description: "BSE stock Futures & Options contracts.",
  },
  "BFO:INDEX": {
    section: "derivatives",
    importance: "IGNORE",
    importanceLabel: "Ignore (for now)",
    targetTable: "rawstocks only",
    description: "BSE index Futures & Options (not spot indices).",
  },
  "NCO:FNO": {
    section: "derivatives",
    importance: "IGNORE",
    importanceLabel: "Ignore",
    targetTable: "rawstocks only",
    description: "NSE commodity Futures & Options contracts.",
  },
  "NCO:COMMODITY": {
    section: "derivatives",
    importance: "IGNORE",
    importanceLabel: "Ignore",
    targetTable: "rawstocks only",
    description: "NSE commodity underlying contracts.",
  },
  "NCO:OTHER": {
    section: "derivatives",
    importance: "IGNORE",
    importanceLabel: "Ignore",
    targetTable: "rawstocks only",
    description: "NSE commodity test entries.",
  },
  "MCX:FNO": {
    section: "derivatives",
    importance: "IGNORE",
    importanceLabel: "Ignore",
    targetTable: "rawstocks only",
    description: "MCX gold, silver, crude, and base-metal Futures & Options.",
  },
  "MCX:INDEX": {
    section: "derivatives",
    importance: "IGNORE",
    importanceLabel: "Ignore",
    targetTable: "rawstocks only",
    description: "MCX commodity indices.",
  },
  "MCX:COMMODITY": {
    section: "derivatives",
    importance: "IGNORE",
    importanceLabel: "Ignore",
    targetTable: "rawstocks only",
    description: "MCX commodity spot / base instruments.",
  },
  "CDS:FNO": {
    section: "derivatives",
    importance: "IGNORE",
    importanceLabel: "Ignore",
    targetTable: "rawstocks only",
    description: "Currency and interest-rate Futures & Options.",
  },
  "CDS:CURRENCY": {
    section: "derivatives",
    importance: "IGNORE",
    importanceLabel: "Ignore",
    targetTable: "rawstocks only",
    description: "Currency pairs & GOI underlying references.",
  },
  "CDS:OTHER": {
    section: "derivatives",
    importance: "IGNORE",
    importanceLabel: "Ignore",
    targetTable: "rawstocks only",
    description: "Currency test / dummy entries.",
  },
  "NCDEX:FNO": {
    section: "derivatives",
    importance: "IGNORE",
    importanceLabel: "Ignore",
    targetTable: "rawstocks only",
    description: "Agricultural commodity futures.",
  },
  "NCDEX:COMMODITY": {
    section: "derivatives",
    importance: "IGNORE",
    importanceLabel: "Ignore",
    targetTable: "rawstocks only",
    description: "Agricultural commodity spot contracts.",
  },
  "NCDEX:INDEX": {
    section: "derivatives",
    importance: "IGNORE",
    importanceLabel: "Ignore",
    targetTable: "rawstocks only",
    description: "Agricultural commodity indices.",
  },
};

const getRawStockTaxonomy = (exchSeg, assetClass) => {
  const ex = String(exchSeg || "").trim().toUpperCase();
  const ac = String(assetClass || "").trim().toUpperCase();
  const key = `${ex}:${ac}`;
  if (TAXONOMY_MAP[key]) return TAXONOMY_MAP[key];

  const isCash = CASH_EXCHANGES.has(ex);
  return {
    section: isCash ? "cash" : "derivatives",
    importance: "IGNORE",
    importanceLabel: "Other",
    targetTable: "rawstocks only",
    description: `${ex || "Unknown"} ${ac || "unclassified"} instruments.`,
  };
};

module.exports = {
  CASH_EXCHANGES,
  TAXONOMY_MAP,
  getRawStockTaxonomy,
};
