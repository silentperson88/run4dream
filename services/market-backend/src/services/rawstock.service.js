const rawstocksRepo = require("../repositories/rawstocks.repository");
const { responseUtils } = require("../utils/Constants/responseContants.utils");
const { getRawStockTaxonomy } = require("../utils/rawStockTaxonomy.util");

exports.getRawStockById = async (id) => {
  const stock = await rawstocksRepo.getById(id);
  if (!stock) throw new Error(responseUtils.RAW_STOCK_NOT_FOUND);
  return stock;
};

exports.createRawStock = async (data, db) => {
  if (!data?.symbol || !data?.name || !(data?.exchange || data?.exch_seg)) {
    throw new Error("symbol, name and exchange are required");
  }
  const stock = await rawstocksRepo.create(data, db);
  if (!stock) throw new Error("Failed to create raw stock");
  return stock;
};

exports.updateRawStock = async (id, data, db) => {
  const stock = await rawstocksRepo.updateById(id, data, db);
  if (!stock) throw new Error(responseUtils.RAW_STOCK_NOT_FOUND);
  return stock;
};

exports.listRawStocks = async ({ page, limit, search, exchanges } = {}) =>
  rawstocksRepo.list({ page, limit, search, exchanges });

exports.getRawStocksSummary = async () => {
  const rawRows = await rawstocksRepo.getSummaryBySegmentAndAssetClass();

  const importanceRank = {
    MUST_USE: 0,
    LATER: 1,
    CLEANUP: 2,
    IGNORE: 3,
  };

  const rows = rawRows
    .map((row) => {
      const meta = getRawStockTaxonomy(row.exch_seg, row.asset_class);
      return {
        ...row,
        section: meta.section,
        importance: meta.importance,
        importanceLabel: meta.importanceLabel,
        targetTable: meta.targetTable,
        description: meta.description,
      };
    })
    .sort((a, b) => {
      if (a.section !== b.section) return a.section === "cash" ? -1 : 1;
      const ra = importanceRank[a.importance] ?? 9;
      const rb = importanceRank[b.importance] ?? 9;
      if (ra !== rb) return ra - rb;
      if (b.total_count !== a.total_count) return b.total_count - a.total_count;
      return a.exch_seg.localeCompare(b.exch_seg);
    });

  const totals = rows.reduce(
    (acc, row) => {
      acc.totalRaw += row.total_count;
      acc.inStockMaster += row.in_stock_master_count;
      acc.activeInMaster += row.active_in_master_count;
      acc.inIndexMaster += row.in_index_master_count;

      if (row.section === "cash" && row.asset_class === "EQUITY") {
        acc.cashEquities += row.total_count;
      } else if (row.section === "cash" && row.asset_class === "INDEX") {
        acc.spotIndices += row.total_count;
      } else if (row.asset_class === "DEBT_BOND") {
        acc.bondsDebt += row.total_count;
      } else if (row.section === "derivatives") {
        acc.derivatives += row.total_count;
      } else {
        acc.other += row.total_count;
      }

      return acc;
    },
    {
      totalRaw: 0,
      cashEquities: 0,
      spotIndices: 0,
      bondsDebt: 0,
      derivatives: 0,
      other: 0,
      inStockMaster: 0,
      activeInMaster: 0,
      inIndexMaster: 0,
    },
  );

  return {
    totals,
    cashRows: rows.filter((r) => r.section === "cash"),
    derivativeRows: rows.filter((r) => r.section === "derivatives"),
    rows,
  };
};
