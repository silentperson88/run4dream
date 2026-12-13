const baseRoute = "";

module.exports = (app) => {
  app.use(`${baseRoute}/admin`, require("./admin.route"));
  app.use(`${baseRoute}/master`, require("./stockMaster.route"));
  app.use(`${baseRoute}/activestock`, require("./activestock.route"));
  app.use(`${baseRoute}/fundamentals`, require("./stockFundamental.route"));
  app.use(`${baseRoute}/eod`, require("./stockOhlcEod.route"));
  app.use(`${baseRoute}/ipo-gmp`, require("./ipoGmp.route"));
  app.use(`${baseRoute}/redis`, require("./redis.route"));
  app.use(`${baseRoute}/historical-universe`, require("./historicalUniverse.route"));
  app.use(`${baseRoute}/stock-shorts`, require("./stockShorts.route"));
  app.use(`${baseRoute}/indices`, require("./indexMarket.route"));
};
