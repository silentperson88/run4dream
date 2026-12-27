require("dotenv").config();
const fs = require("fs");
const path = require("path");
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

const normalizeLocalTarget = (url, fallback) =>
  String(url || fallback).replace("://localhost", "://127.0.0.1");

app.use(
  "/api/v1/ticker",
  createProxyMiddleware({
    target: normalizeLocalTarget(process.env.MARKET_BACKEND_URL, "http://127.0.0.1:8002"),
    changeOrigin: true,
    pathRewrite: { "^/api/v1/ticker": "" },
  }),
);

app.use(
  "/api/v1/user",
  createProxyMiddleware({
    target: normalizeLocalTarget(process.env.USER_BACKEND_URL, "http://127.0.0.1:8001"),
    changeOrigin: true,
    pathRewrite: { "^/api/v1/user": "" },
  }),
);

app.use(
  "/api/v1/content",
  createProxyMiddleware({
    target: normalizeLocalTarget(process.env.CONTENT_BACKEND_URL, "http://127.0.0.1:8003"),
    changeOrigin: true,
    pathRewrite: { "^/api/v1/content": "" },
  }),
);

// Locate static Next.js export directory (supports server /opt/ab/SMRTLEY_frontend/out and local monorepo layout)
const resolveFrontendDistDir = () => {
  const candidates = [
    process.env.FRONTEND_DIST_DIR,
    path.resolve(__dirname, "../../SMRTLEY_frontend/out"),
    path.resolve(__dirname, "../../run4dream_frontend/SMRTLEY_frontend/out"),
  ].filter(Boolean);

  for (const rawDir of candidates) {
    const dir = path.isAbsolute(rawDir) ? rawDir : path.resolve(__dirname, rawDir);
    if (fs.existsSync(dir) && fs.existsSync(path.join(dir, "index.html"))) {
      return dir;
    }
  }
  return null;
};

const DYNAMIC_ROUTE_FALLBACKS = [
  {
    pattern: /^\/portfolio-stocks\/[^/]+\/?$/,
    file: path.join("portfolio-stocks", "[id]", "index.html"),
  },
  {
    pattern: /^\/stock-fundamental\/[^/]+\/?$/,
    file: path.join("stock-fundamental", "[symbol]", "index.html"),
  },
  {
    pattern: /^\/stock-fundamental-structured\/[^/]+\/?$/,
    file: path.join("stock-fundamental-structured", "[symbol]", "index.html"),
  },
];

const frontendDistDir = resolveFrontendDistDir();

if (frontendDistDir) {
  app.use(express.static(frontendDistDir, { index: "index.html" }));

  // Express 4 & 5 safe GET fallback for Next.js static export routes & dynamic [id]/[symbol] pages
  app.use((req, res, next) => {
    if (req.method !== "GET" || req.path.startsWith("/api/")) {
      return next();
    }

    const cleanPath = decodeURIComponent(req.path || "/");
    const safeRel = path.normalize(cleanPath).replace(/^(\.\.[/\\])+/, "").replace(/^[/\\]+/, "");

    // 1. Check exact static page folder (e.g. /live-stocks/ -> live-stocks/index.html)
    const nestedIndex = path.join(frontendDistDir, safeRel, "index.html");
    if (safeRel && fs.existsSync(nestedIndex)) {
      return res.sendFile(nestedIndex);
    }

    // 2. Check dynamic client-routed pages ([id], [symbol])
    for (const rule of DYNAMIC_ROUTE_FALLBACKS) {
      if (rule.pattern.test(cleanPath)) {
        const target = path.join(frontendDistDir, rule.file);
        if (fs.existsSync(target)) {
          return res.sendFile(target);
        }
      }
    }

    // 3. Fallback to exported 404.html (or root index.html)
    const notFoundPath = path.join(frontendDistDir, "404", "index.html");
    if (fs.existsSync(notFoundPath)) {
      return res.status(404).sendFile(notFoundPath);
    }
    const flatNotFound = path.join(frontendDistDir, "404.html");
    if (fs.existsSync(flatNotFound)) {
      return res.status(404).sendFile(flatNotFound);
    }
    return res.sendFile(path.join(frontendDistDir, "index.html"));
  });

  console.log(`Serving frontend static build from: ${frontendDistDir}`);
} else {
  console.log(
    "Frontend static build (out/) not found — running gateway in API-only mode. " +
      "Build frontend with `npm run build:export` or set FRONTEND_DIST_DIR.",
  );
}

const port = Number(process.env.PORT || 8000);
app.listen(port, "0.0.0.0", () => console.log(`Gateway listening on ${port}`));
