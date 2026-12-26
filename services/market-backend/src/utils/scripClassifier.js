const { isMutualFundIsin, isMutualFundIssuerOrName } = require("./exchangeLists.util");

const NSE_EQUITY_SERIES = new Set(["EQ", "BE", "SM", "ST"]);
const NSE_NON_TRADABLE_EQUITY_SERIES = new Set(["BZ", "BL", "GC", "IL", "IT"]);
const DEBT_SERIES_PATTERN = /^(SG|GS|TB|GB|NC|ND|NH|NI|N\d+|Y\d+|Z\d+|D\d+|P\d+|W\d+)$/i;
const RIGHTS_SERIES_PATTERN = /^RE\d*$/i;
const REIT_INVIT_SERIES_PATTERN = /^(IV|RR)$/i;
const MF_SERIES_PATTERN = /^MF$/i;
const ETF_NAME_OR_SYMBOL_PATTERN = /(BEES|ETF|GOLDETF|SILVERETF|LIQUIDCASE|TATAGOLD|TATSILV|SETF|NIFTYIETF|SENSEXIETF|MIDCAPIETF|SMALLCAPETF|GILT5YBEES|SDL26BEES)/i;
// BSE segregated mutual fund plan codes typically start with "0" + digit (e.g. 08ABB, 08MPD, 08QPD),
// whereas real equities can start with non-zero digits (e.g. 63MOONS, 3MINDIA).
const BSE_ZERO_PREFIX_MF_PLAN_PATTERN = /^0[0-9][A-Z]{2,5}$/i;

function isBseMfPlanSymbol(symbol, bseMeta = null) {
  if (bseMeta?.isMutualFundUnit) return true;
  if (bseMeta?.isin && isMutualFundIsin(bseMeta.isin)) return true;
  if (bseMeta?.issuerName && isMutualFundIssuerOrName(bseMeta.issuerName)) return true;
  if (bseMeta?.secName && isMutualFundIssuerOrName(bseMeta.secName)) return true;
  // If BSE Equity.csv explicitly identifies a non-MF equity (INE... ISIN), do not mark it MF_ETF.
  if (bseMeta?.isin && /^INE[A-Z0-9]{9}$/.test(String(bseMeta.isin).trim().toUpperCase())) {
    return false;
  }
  return BSE_ZERO_PREFIX_MF_PLAN_PATTERN.test(String(symbol || "").trim().toUpperCase());
}

function extractSeriesAndBase(symbol, exchSeg) {
  const clean = String(symbol || "").trim().toUpperCase();
  const dashIdx = clean.lastIndexOf("-");
  if ((exchSeg === "NSE" || exchSeg === "BSE") && dashIdx > 0) {
    const suffix = clean.slice(dashIdx + 1);
    if (suffix.length >= 1 && suffix.length <= 5) {
      return {
        series: suffix,
        baseSymbol: clean.slice(0, dashIdx),
      };
    }
  }
  return {
    series: "",
    baseSymbol: clean,
  };
}

function isEtfScrip(symbol, name, series) {
  if (String(series || "").toUpperCase() === "MF") return true;
  const s = String(symbol || "").toUpperCase();
  const n = String(name || "").toUpperCase();
  return ETF_NAME_OR_SYMBOL_PATTERN.test(s) || /\bETF\b|\bBEES\b/.test(n);
}

function classifyScrip({ token, symbol, name, exchSeg, instrumentType, bseMeta = null }) {
  const cleanToken = String(token || "").trim();
  const cleanSymbol = String(symbol || "").trim().toUpperCase();
  const cleanName = String(name || "").trim().toUpperCase();
  const cleanExch = String(exchSeg || "").trim().toUpperCase();
  const cleanInst = String(instrumentType || "").trim().toUpperCase();

  const { series, baseSymbol } = extractSeriesAndBase(cleanSymbol, cleanExch);

  if (/NSETEST/i.test(cleanSymbol) || /NSETEST/i.test(cleanName)) {
    return { assetClass: "OTHER", series, baseSymbol, isTradableCandidate: false, isEtf: false };
  }

  if (cleanInst === "AMXIDX" || cleanInst.includes("IDX")) {
    return { assetClass: "INDEX", series, baseSymbol, isTradableCandidate: false, isEtf: false };
  }

  if (
    cleanExch === "NFO" ||
    cleanExch === "BFO" ||
    cleanInst.startsWith("FUT") ||
    cleanInst.startsWith("OPT")
  ) {
    return { assetClass: "FNO", series, baseSymbol, isTradableCandidate: false, isEtf: false };
  }

  if (cleanExch === "MCX" || cleanExch === "NCDEX" || cleanExch === "NCO") {
    return { assetClass: "COMMODITY", series, baseSymbol, isTradableCandidate: false, isEtf: false };
  }

  if (cleanExch === "CDS") {
    return { assetClass: "CURRENCY", series, baseSymbol, isTradableCandidate: false, isEtf: false };
  }

  if (cleanExch === "NSE" || cleanExch === "BSE") {
    if (RIGHTS_SERIES_PATTERN.test(series) || cleanSymbol.endsWith("-RE")) {
      return { assetClass: "RIGHTS", series, baseSymbol, isTradableCandidate: false, isEtf: false };
    }

    if (
      DEBT_SERIES_PATTERN.test(series) ||
      /^\d{3,4}(GS|SG|TB|SDL)\d*/i.test(cleanSymbol) ||
      /^(SGB|GOI|SDL|NCD)/i.test(cleanSymbol) ||
      /G-SEC|T-BILL|STATE GOVT|DEBENTURE/i.test(cleanName)
    ) {
      return { assetClass: "DEBT_BOND", series, baseSymbol, isTradableCandidate: false, isEtf: false };
    }

    // BSE debt/NCD/G-sec/SDL scrip codes are 6-digit tokens starting with 7, 8, or 9;
    // 1-3 digit BSE tokens (BSX, BANKEX, SX50) are index spot aliases;
    // BSE listed equities use 6-digit tokens starting with 5 (500000-599999).
    if (cleanExch === "BSE") {
      if (/^[0-9]{1,3}$/.test(cleanToken)) {
        return { assetClass: "INDEX", series, baseSymbol, isTradableCandidate: false, isEtf: false };
      }
      if (/^[789][0-9]{5}$/.test(cleanToken)) {
        return { assetClass: "DEBT_BOND", series, baseSymbol, isTradableCandidate: false, isEtf: false };
      }
      if (isBseMfPlanSymbol(cleanSymbol, bseMeta)) {
        return { assetClass: "MF_ETF", series, baseSymbol, isTradableCandidate: false, isEtf: true };
      }
    }

    if (MF_SERIES_PATTERN.test(series)) {
      return { assetClass: "MF_ETF", series, baseSymbol, isTradableCandidate: false, isEtf: true };
    }

    if (REIT_INVIT_SERIES_PATTERN.test(series)) {
      return { assetClass: "REIT_INVIT", series, baseSymbol, isTradableCandidate: false, isEtf: false };
    }

    if (cleanInst === "" || cleanInst === "EQ") {
      const etfFlag = isEtfScrip(cleanSymbol, cleanName, series);

      if (cleanExch === "NSE") {
        const isTradable = Boolean(cleanToken) && NSE_EQUITY_SERIES.has(series);
        const isEquity =
          NSE_EQUITY_SERIES.has(series) ||
          NSE_NON_TRADABLE_EQUITY_SERIES.has(series) ||
          series === "";
        return {
          assetClass: isEquity ? "EQUITY" : "OTHER",
          series,
          baseSymbol,
          isTradableCandidate: isTradable,
          isEtf: etfFlag,
        };
      }

      const bseExcludedSeries = new Set(["B", "F", "G", "E", "D"]);
      const isBseEquityToken = /^[56][0-9]{5}$/.test(cleanToken);
      const isTradable =
        isBseEquityToken &&
        !bseExcludedSeries.has(series) &&
        !cleanSymbol.startsWith("IN00");
      return {
        assetClass: isBseEquityToken ? "EQUITY" : "OTHER",
        series,
        baseSymbol,
        isTradableCandidate: isTradable,
        isEtf: etfFlag,
      };
    }
  }

  return { assetClass: "OTHER", series, baseSymbol, isTradableCandidate: false, isEtf: false };
}

module.exports = {
  extractSeriesAndBase,
  isEtfScrip,
  isBseMfPlanSymbol,
  classifyScrip,
};
