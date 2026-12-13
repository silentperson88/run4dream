const indexRepo = require("../repositories/indexMarket.repository");
const { syncIndicesEod } = require("../scripts/sync-indices-eod.script");

async function listIndices(filters) {
  return indexRepo.listIndices(filters);
}

async function getIndexEod({ symbol, exchange, fromDate, toDate, limit }) {
  const indexRow = await indexRepo.getBySymbol(symbol, exchange);
  if (!indexRow) {
    throw new Error(`Index not found: ${symbol}`);
  }
  const candles = await indexRepo.getIndexEodRange({
    indexId: indexRow.id,
    fromDate,
    toDate,
    limit: limit || 5000,
  });
  return { index: indexRow, candles };
}

async function syncIndexEod({ symbol, exchange, fromDate, toDate }) {
  const indexRow = await indexRepo.getBySymbol(symbol, exchange);
  if (!indexRow) {
    throw new Error(`Index not found: ${symbol}`);
  }
  if (!indexRow.token) {
    throw new Error(`Index ${indexRow.symbol} has no Angel One token. Run seed:rawstocks first.`);
  }

  const cliArgs = [`--symbol=${indexRow.symbol}`, `--from=${fromDate || "2011-01-01"}`];
  if (toDate) {
    cliArgs.push(`--to=${toDate}`);
  }

  const summary = await syncIndicesEod(cliArgs);

  return {
    index: await indexRepo.getBySymbol(indexRow.symbol, indexRow.exchange),
    upserted: summary?.candlesUpserted || 0,
    summary,
  };
}

module.exports = {
  listIndices,
  getIndexEod,
  syncIndexEod,
};
