const STANDARD_PEER_COLUMNS = [
  {
    key: "cmp",
    match: /\bCMP\b/i,
    label: "CMP",
    unit: "Rs.",
    tooltip: "Current Market Price (Rs.)",
  },
  {
    key: "pe",
    match: /\bP\/E\b/i,
    label: "P/E",
    unit: "",
    tooltip: "Price to Earning",
  },
  {
    key: "mar_cap",
    match: /\bMar\s*Cap\b/i,
    label: "Mar Cap",
    unit: "Rs.Cr.",
    tooltip: "Market Capitalization (Rs. Cr.)",
  },
  {
    key: "div_yld",
    match: /\bDiv\s*Yld\b/i,
    label: "Div Yld",
    unit: "%",
    tooltip: "Dividend Yield (%)",
  },
  {
    key: "np_qtr",
    match: /\bNP\s*Qtr\b/i,
    label: "NP Qtr",
    unit: "Rs.Cr.",
    tooltip: "Net Profit - Latest Quarter (Rs. Cr.)",
  },
  {
    key: "qtr_profit_var",
    match: /\bQtr\s*Profit\s*Var\b/i,
    label: "Qtr Profit Var",
    unit: "%",
    tooltip: "YoY Quarterly Profit Growth (%)",
  },
  {
    key: "sales_qtr",
    match: /\bSales\s*Qtr\b/i,
    label: "Sales Qtr",
    unit: "Rs.Cr.",
    tooltip: "Sales - Latest Quarter (Rs. Cr.)",
  },
  {
    key: "qtr_sales_var",
    match: /\bQtr\s*Sales\s*Var\b/i,
    label: "Qtr Sales Var",
    unit: "%",
    tooltip: "YoY Quarterly Sales Growth (%)",
  },
  {
    key: "roce",
    match: /\bROCE\b/i,
    label: "ROCE",
    unit: "%",
    tooltip: "Return on Capital Employed (%)",
  },
];

const cleanWs = (val) => String(val ?? "").replace(/\s+/g, " ").trim();

const toSlugKey = (label, fallback = "col") => {
  const s = cleanWs(label)
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, "_")
    .replace(/^_+|_+$/g, "");
  return s || fallback;
};

const parsePeerHeader = (rawHeader, index = 0) => {
  const raw = cleanWs(rawHeader);
  if (!raw) {
    return {
      key: `col_${index}`,
      label: index === 0 ? "Company" : `Col ${index}`,
      unit: "",
      tooltip: "",
      isStandard: false,
      raw: "",
    };
  }

  for (const std of STANDARD_PEER_COLUMNS) {
    if (std.match.test(raw)) {
      return {
        key: std.key,
        label: std.label,
        unit: std.unit,
        tooltip: std.tooltip,
        isStandard: true,
        raw,
      };
    }
  }

  // Extract optional leading unit like "₹ cr", "Rs.Cr.", "acres", "ckm", "MVA", "million"
  let unit = "";
  let rest = raw;
  const unitMatch = rest.match(
    /^(₹\s*crore|₹\s*cr\.?|Rs\.?\s*Cr\.?|Rs\.?|acres|ckm|MVA|million|billion|GW|MW|MT|km|sq\.?\s*ft\.?|msf)\s+(.+)$/i,
  );
  if (unitMatch) {
    unit = cleanWs(unitMatch[1]);
    rest = cleanWs(unitMatch[2]);
  }

  // Split short label from longer description (Screener puts short title first, then tooltip text)
  let label = rest;
  let tooltip = "";
  if (index === 0) {
    return {
      key: "company",
      label: "Company",
      unit: "",
      tooltip: raw,
      isStandard: false,
      raw,
    };
  }

  // Known Screener pattern: "RE share Real estate revenue share" or "Presales Annual residential pre-sales value"
  const words = rest.split(" ");
  if (words.length >= 3) {
    const shortEnd = words.length >= 4 && /^(share|inc|var|cap|yld|qtr|%|mt|mw|gw)$/i.test(words[1])
      ? 2
      : /^(annual|average|operational|cumulative|real|related|chemicals|pharma|installed|capacity|transmission|distribution|net|total|gross)/i.test(words[1])
      ? 1
      : 2;
    label = words.slice(0, shortEnd).join(" ");
    tooltip = raw;
  } else {
    tooltip = raw;
  }

  return {
    key: toSlugKey(label, `kpi_${index}`),
    label,
    unit,
    tooltip,
    isStandard: false,
    raw,
  };
};

const parsePeerKpiCell = (rawText) => {
  const raw = cleanWs(rawText);
  if (!raw || raw === "—" || raw === "-" || raw === "--") {
    return { value: null, subtitle: null, sourceDate: null };
  }

  // Strip trailing "Source" word
  const cleaned = raw.replace(/\s*\bSource\s*$/i, "").trim();

  // Pattern: "<value> <description> · <Mon YYYY>"
  const match = cleaned.match(
    /^([<>~≈+-]?[\d.,]+%?(?:\s*(?:x|cr|crore|mw|gw|mt|msf|ckm|mva|k|m|b))?)\s*(.*)$/i,
  );
  if (!match) {
    return { value: cleaned, subtitle: null, sourceDate: null };
  }

  const value = cleanWs(match[1]);
  let rest = cleanWs(match[2]);
  let sourceDate = null;

  const dateMatch = rest.match(/·\s*([A-Za-z]{3,9}\s+\d{4}|FY\d{2,4}|\d{4})$/i);
  if (dateMatch) {
    sourceDate = cleanWs(dateMatch[1]);
    rest = cleanWs(rest.slice(0, dateMatch.index)).replace(/·\s*$/, "").trim();
  }

  return {
    value: value || null,
    subtitle: rest || null,
    sourceDate,
  };
};

const parseLegacyCompanyCell = (rawText) => {
  const raw = cleanWs(rawText);
  if (!raw) return { name: "", badge: null, summary: null, url: null };
  if (raw.length <= 42 && !/[.!?].*\s/.test(raw)) {
    return { name: raw, badge: null, summary: null, url: null };
  }

  // Look for summary start phrases typical of Screener AI peer cards
  const summaryStart = raw.search(
    /\s+(Main company:|Much |Larger |Smaller |Shares |Closer |Tiny |India's |Global |Largest |Mumbai |South |North |Wire-rope|Rope-focused|Integrated |Pure-play |Diversified |Direct |Peers |Stronger |Weaker |Well |Fast|Leading |Market |Focused |Regional |Established |Mid-|Small |Large |Micro |Listed |Public |Private |State-owned |Flagship |Domestic |Export)/i,
  );

  let head = raw;
  let summary = null;
  if (summaryStart > 0) {
    head = raw.slice(0, summaryStart).trim();
    summary = raw.slice(summaryStart).trim();
  } else {
    // Fallback: split at first sentence break after 20 chars
    const words = raw.split(" ");
    if (words.length > 6) {
      head = words.slice(0, 3).join(" ");
      summary = words.slice(3).join(" ");
    }
  }

  // Try splitting company name from short badge (e.g. "Brigade Enterpr. South India developer")
  let name = head;
  let badge = null;
  const suffixSplit = head.match(
    /^([A-Z][A-Za-z0-9&.'\-]*(?:\s+(?:[A-Z][A-Za-z0-9&.'\-]*|of|and|&|Co\.|Inds\.?|Ltd\.?|Enterpr\.?|Sol\.?|Infra\.?|Power|Bank|Finance|Realty|Drugs|Chemicals|Metals|Wires|Housing|Energy|Pharma|Steel|Cement)){0,3}?)\s+(.{4,40})$/,
  );
  if (suffixSplit) {
    const candidateName = cleanWs(suffixSplit[1]);
    const candidateBadge = cleanWs(suffixSplit[2]);
    // Only split into badge if the tail actually looks like a descriptive tag (2+ words or starts lowercase)
    if (
      candidateBadge.split(" ").length >= 2 ||
      /^(developer|leader|major|specialist|utility|bank|nbFc|insurer|maker|player|peer|manufacturer)/i.test(
        candidateBadge,
      )
    ) {
      name = candidateName;
      badge = candidateBadge;
    }
  }

  // Special case: "Brigade Enterpr. South India developer" where regex grabbed too many capitalized words
  const headWords = head.split(" ");
  if (!badge && headWords.length >= 4) {
    name = headWords.slice(0, 2).join(" ");
    badge = headWords.slice(2).join(" ");
  }

  return { name, badge, summary, url: null };
};

const isOtherSimilarMarker = (value) =>
  /other\s+similar\s+companies/i.test(cleanWs(value));

const isBlankCell = (value) => {
  const s = cleanWs(value);
  return s === "" || s === "-" || s === "--" || s === "—";
};

const normalizeStandardMap = (stdColumns, values) => {
  const map = {};
  stdColumns.forEach((col, i) => {
    const val = cleanWs(values[i] ?? "");
    map[col.label] = val === "" || val === "—" ? null : val;
  });
  return map;
};

const normalizeLegacyPeersTable = (peersNode = {}) => {
  // Already normalized structured object
  if (
    peersNode &&
    Array.isArray(peersNode.columns) &&
    Array.isArray(peersNode.primary_peers) &&
    Array.isArray(peersNode.other_peers)
  ) {
    return peersNode;
  }

  const mainTable = peersNode?.main_table || peersNode || {};
  const rawHeaders = Array.isArray(mainTable.headers) ? mainTable.headers : [];
  const rawRows = Array.isArray(mainTable.rows) ? mainTable.rows : [];
  if (!rawHeaders.length || !rawRows.length) {
    return {
      title: "Peers",
      sector_label: null,
      columns: [],
      headers: [],
      header_tooltips: [],
      standard_headers: [],
      standard_tooltips: [],
      primary_peers: [],
      other_peers: [],
      main_table: {
        title: "Peers",
        headers: rawHeaders,
        rows: rawRows,
        table_class: mainTable.table_class || null,
      },
    };
  }

  const columns = rawHeaders.map((h, i) => parsePeerHeader(h, i));
  const sectorLabel = cleanWs(rawHeaders[0]) || null;

  // Locate where the trailing standard numeric columns start
  const firstStdIdx = columns.findIndex((c) => c.isStandard);
  const stdColumns = firstStdIdx >= 0 ? columns.slice(firstStdIdx) : [];
  const kpiColumns = firstStdIdx > 1 ? columns.slice(1, firstStdIdx) : [];
  const stdCount = stdColumns.length;

  const primaryPeers = [];
  const otherPeers = [];
  let inOtherSection = false;

  for (const rawRow of rawRows) {
    if (!Array.isArray(rawRow) || !rawRow.length) continue;

    // Detect "Other similar companies" sub-table divider embedded inside col 0 or col 1
    const markerIdx = rawRow.findIndex((cell) => isOtherSimilarMarker(cell));
    if (markerIdx === 0 && rawRow.slice(1).every(isBlankCell)) {
      inOtherSection = true;
      continue;
    }

    let rowValues = rawRow.map(cleanWs);
    if (markerIdx === 1) {
      inOtherSection = true;
      // Shift out the embedded "Other similar companies" marker cell in col 1
      rowValues = [rowValues[0], ...rowValues.slice(2)];
    }

    // Also detect legacy rows shifted left when KPI columns are absent (trailing cells blank)
    const nonEmptyCount = rowValues.filter((v) => !isBlankCell(v)).length;
    const looksShiftedOther =
      inOtherSection ||
      (kpiColumns.length > 0 &&
        stdCount > 0 &&
        nonEmptyCount <= stdCount + 1 &&
        rowValues.slice(stdCount + 1).every(isBlankCell));

    if (looksShiftedOther && stdCount > 0) {
      inOtherSection = true;
      const company = parseLegacyCompanyCell(rowValues[0]);
      const stdValues = rowValues.slice(1, 1 + stdCount);
      otherPeers.push({
        name: company.name,
        url: company.url,
        standard: normalizeStandardMap(stdColumns, stdValues),
        standard_values: stdColumns.map((_, i) => {
          const v = cleanWs(stdValues[i] ?? "");
          return v === "" || v === "—" ? null : v;
        }),
      });
      continue;
    }

    const company = parseLegacyCompanyCell(rowValues[0]);
    const kpis = kpiColumns.map((col, idx) => {
      const parsed = parsePeerKpiCell(rowValues[1 + idx]);
      return {
        key: col.key,
        label: col.label,
        unit: col.unit,
        tooltip: col.tooltip,
        value: parsed.value,
        subtitle: parsed.subtitle,
        sourceDate: parsed.sourceDate,
      };
    });

    const stdValues =
      firstStdIdx >= 0
        ? rowValues.slice(firstStdIdx, firstStdIdx + stdCount)
        : [];
    const normalizedStdValues = stdColumns.map((_, i) => {
      const v = cleanWs(stdValues[i] ?? "");
      return v === "" || v === "—" ? null : v;
    });

    primaryPeers.push({
      name: company.name,
      badge: company.badge,
      summary: company.summary,
      url: company.url,
      kpis,
      standard: normalizeStandardMap(stdColumns, stdValues),
      standard_values: normalizedStdValues,
    });
  }

  const shortHeaders = columns.map((c) => c.label);
  const headerTooltips = columns.map((c) => c.tooltip || c.label);

  // Build properly aligned backward-compatible main_table (primary peers first; other peers aligned right!)
  const alignedRows = [
    ...primaryPeers.map((p) => [
      p.name,
      ...p.kpis.map((k) => k.value ?? ""),
      ...p.standard_values.map((v) => v ?? ""),
    ]),
    ...otherPeers.map((p) => [
      p.name,
      ...kpiColumns.map(() => ""),
      ...p.standard_values.map((v) => v ?? ""),
    ]),
  ];

  return {
    title: "Peers",
    sector_label: sectorLabel,
    columns: columns.map(({ raw: _raw, ...rest }) => rest),
    headers: shortHeaders,
    header_tooltips: headerTooltips,
    standard_headers: stdColumns.map((c) => c.label),
    standard_tooltips: stdColumns.map((c) => c.tooltip),
    primary_peers: primaryPeers,
    other_peers: otherPeers,
    main_table: {
      title: "Peers",
      headers: shortHeaders,
      rows: alignedRows,
      table_class: mainTable.table_class || null,
    },
  };
};

module.exports = {
  STANDARD_PEER_COLUMNS,
  parsePeerHeader,
  parsePeerKpiCell,
  parseLegacyCompanyCell,
  normalizeLegacyPeersTable,
  normalizeStandardMap,
  isOtherSimilarMarker,
};
