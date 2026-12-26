const fs = require("fs");
const path = require("path");

const NSE_CSV_PATH = path.resolve(__dirname, "../../../../../BSE-NSE List/EQUITY_L.csv");
const BSE_CSV_PATH = path.resolve(__dirname, "../../../../../BSE-NSE List/Equity.csv");

const CORE_BSE_GROUPS = new Set(["A", "B"]);
const EXCLUDED_BSE_GROUPS = new Set(["Z", "ZP", "ZY", "P", "R", "Y"]);

function parseCsvLine(line) {
  const out = [];
  let cur = "";
  let inQ = false;
  for (let i = 0; i < line.length; i += 1) {
    const ch = line[i];
    if (ch === '"') {
      inQ = !inQ;
      continue;
    }
    if (ch === "," && !inQ) {
      out.push(cur.trim());
      cur = "";
      continue;
    }
    cur += ch;
  }
  out.push(cur.trim());
  return out;
}

function parseNseListingDate(raw) {
  const m = String(raw || "").trim().match(/^(\d{2})-([A-Z]{3})-(\d{4})$/i);
  if (!m) return null;
  const months = {
    JAN: "01", FEB: "02", MAR: "03", APR: "04", MAY: "05", JUN: "06",
    JUL: "07", AUG: "08", SEP: "09", OCT: "10", NOV: "11", DEC: "12",
  };
  const mm = months[m[2].toUpperCase()];
  if (!mm) return null;
  return `${m[3]}-${mm}-${m[1]}`;
}

function isMutualFundIsin(isin) {
  const clean = String(isin || "").trim().toUpperCase();
  return /^INF[A-Z0-9]{9}$/.test(clean);
}

function isMutualFundIssuerOrName(text) {
  return /\bMUTUAL\s+FUND\b|\bSEGREGATED\s+PORTFOLIO\b|\bDIVIDEND\s+PLAN\b/i.test(
    String(text || ""),
  );
}

function loadNseMap() {
  const bySymbol = new Map();
  if (!fs.existsSync(NSE_CSV_PATH)) return bySymbol;
  const lines = fs.readFileSync(NSE_CSV_PATH, "utf8").split(/\r?\n/).filter(Boolean);
  for (let i = 1; i < lines.length; i += 1) {
    const c = parseCsvLine(lines[i]);
    const symbol = String(c[0] || "").trim().toUpperCase();
    if (!symbol) continue;
    bySymbol.set(symbol, {
      name: String(c[1] || "").trim(),
      series: String(c[2] || "").trim().toUpperCase(),
      listingDate: parseNseListingDate(c[3]),
      isin: String(c[6] || "").trim().toUpperCase() || null,
    });
  }
  return bySymbol;
}

function loadBseMaps() {
  const byCode = new Map();
  const byIsin = new Map();
  const byId = new Map();
  if (!fs.existsSync(BSE_CSV_PATH)) return { byCode, byIsin, byId };
  const lines = fs.readFileSync(BSE_CSV_PATH, "utf8").split(/\r?\n/).filter(Boolean);
  for (let i = 1; i < lines.length; i += 1) {
    const c = parseCsvLine(lines[i]);
    const code = String(c[0] || "").trim();
    const issuerName = String(c[1] || "").trim();
    const secId = String(c[2] || "").trim().toUpperCase();
    const secName = String(c[3] || "").trim();
    const status = String(c[4] || "").trim();
    const group = String(c[5] || "").trim().toUpperCase();
    const isinRaw = String(c[7] || "").trim().toUpperCase();
    const inst = String(c[8] || "").trim();
    if (!code) continue;

    const isin = isinRaw && isinRaw !== "NA" ? isinRaw : null;
    const entry = {
      code,
      issuerName,
      secId,
      secName,
      status,
      group,
      isin,
      inst,
      isMutualFundUnit:
        isMutualFundIsin(isin) ||
        isMutualFundIssuerOrName(issuerName) ||
        isMutualFundIssuerOrName(secName),
    };
    byCode.set(code, entry);
    if (entry.isin && entry.status.toLowerCase() === "active") {
      byIsin.set(entry.isin, entry);
    }
    if (secId && entry.status.toLowerCase() === "active") {
      byId.set(secId, entry);
    }
  }
  return { byCode, byIsin, byId };
}

module.exports = {
  NSE_CSV_PATH,
  BSE_CSV_PATH,
  CORE_BSE_GROUPS,
  EXCLUDED_BSE_GROUPS,
  parseCsvLine,
  parseNseListingDate,
  isMutualFundIsin,
  isMutualFundIssuerOrName,
  loadNseMap,
  loadBseMaps,
};
