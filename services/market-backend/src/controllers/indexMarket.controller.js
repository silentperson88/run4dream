const indexMarketService = require("../services/indexMarket.service");

exports.listIndices = async (req, res) => {
  try {
    const rows = await indexMarketService.listIndices({
      exchange: req.query?.exchange,
      category: req.query?.category,
      activeOnly: req.query?.activeOnly !== "false",
    });
    return res.json({ success: true, data: rows });
  } catch (err) {
    return res.status(500).json({ success: false, message: err.message });
  }
};

exports.getIndexEod = async (req, res) => {
  try {
    const data = await indexMarketService.getIndexEod({
      symbol: req.params.symbol,
      exchange: req.query?.exchange,
      fromDate: req.query?.fromDate,
      toDate: req.query?.toDate,
      limit: req.query?.limit,
    });
    return res.json({ success: true, data });
  } catch (err) {
    return res.status(404).json({ success: false, message: err.message });
  }
};

exports.syncIndexEod = async (req, res) => {
  try {
    const data = await indexMarketService.syncIndexEod({
      symbol: req.body?.symbol,
      exchange: req.body?.exchange,
      fromDate: req.body?.fromDate,
      toDate: req.body?.toDate,
    });
    return res.json({ success: true, data });
  } catch (err) {
    return res.status(400).json({ success: false, message: err.message });
  }
};
