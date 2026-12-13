const baseRoute = "";

const mountRoutes = (app, prefix = "") => {
  app.use(`${prefix}/news-content/new-approach`, require("./newsApproach.routes"));
  app.use(`${prefix}/news-content/bse`, require("./newsIngest.routes"));
};

const BaseRoutes = (app) => {
  mountRoutes(app, baseRoute);
  // Keep the API reachable both directly and through the gateway rewrite.
  mountRoutes(app, "/api/v1/content");
};

module.exports = { BaseRoutes };
