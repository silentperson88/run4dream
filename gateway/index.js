require("dotenv").config();
const express = require("express");
const { createProxyMiddleware } = require("http-proxy-middleware");

const app = express();

app.use((req, res, next) => {
  res.header("Access-Control-Allow-Origin", "*");
  res.header(
    "Access-Control-Allow-Methods",
    "GET,HEAD,PUT,PATCH,POST,DELETE,OPTIONS",
  );
  res.header(
    "Access-Control-Allow-Headers",
    "Origin, X-Requested-With, Content-Type, Accept, Authorization",
  );
  if (req.method === "OPTIONS") {
    return res.sendStatus(204);
  }
  return next();
});

app.use(
  "/api/v1/ticker",
  createProxyMiddleware({
    target: process.env.MARKET_BACKEND_URL || "http://localhost:8002",
    changeOrigin: true,
    pathRewrite: { "^/api/v1/ticker": "" },
  }),
);

app.use(
  "/api/v1/user",
  createProxyMiddleware({
    target: process.env.USER_BACKEND_URL || "http://localhost:8001",
    changeOrigin: true,
    pathRewrite: { "^/api/v1/user": "" },
  }),
);

app.use(
  "/api/v1/content",
  createProxyMiddleware({
    target: process.env.CONTENT_BACKEND_URL || "http://localhost:8003",
    changeOrigin: true,
    pathRewrite: { "^/api/v1/content": "" },
  }),
);

const port = Number(process.env.PORT || 8000);
app.listen(port, "0.0.0.0", () => console.log(`Gateway listening on ${port}`));
