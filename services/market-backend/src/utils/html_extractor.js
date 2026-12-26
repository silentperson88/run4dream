const cheerio = require("cheerio");
const { launchChromium } = require("./browserLauncher");
const {
  parsePeerHeader,
  parsePeerKpiCell,
  normalizeStandardMap,
  isOtherSimilarMarker,
} = require("./screenerPeers.util");

const DEFAULT_WAIT_FOR = "#peers";

const normalizeText = (text) => (text || "").replace(/\s+/g, " ").trim();

const fetchHtmlRendered = async (url, options = {}) => {
  const waitFor = options.waitFor || DEFAULT_WAIT_FOR;
  const expandButtons = options.expandButtons !== false;
  const waitUntil = options.waitUntil || "networkidle";
  const externalBrowser = options.browser || null;

  const browser = externalBrowser || (await launchChromium());
  const page = await browser.newPage();
  page.on("pageerror", (err) => {
    const message = err?.message || String(err);
    if (message.includes("onError is not a function")) return;
    console.warn("Page error:", message);
  });
  await page.goto(url, { waitUntil });

  if (waitFor) {
    try {
      await page.waitForSelector(waitFor, { timeout: 15000 });
    } catch (err) {
      // ignore wait timeout
    }
  }

  if (expandButtons) {
    try {
      const buttons = await page.$$("button.button-plain");
      for (const btn of buttons) {
        try {
          await btn.click();
        } catch (err) {
          // ignore click failures
        }
      }
    } catch (err) {
      // ignore lookup failures
    }
  }

  const html = await page.content();
  await page.close().catch(() => {});
  if (!externalBrowser) {
    await browser.close();
  }
  return html;
};

const extractCompanyInfo = ($) => {
  const container = $(".company-info").first();
  if (!container.length) return {};

  let companyName = normalizeText(container.find("h1").first().text());
  if (!companyName) {
    companyName = normalizeText($("h1").first().text());
  }
  const about = normalizeText(
    container.find(".company-profile .about").first().text(),
  );
  const keyPoints = normalizeText(
    container.find(".company-profile .commentary").first().text(),
  );

  const links = [];
  container.find(".company-links a").each((_, el) => {
    const $el = $(el);
    const href = $el.attr("href");
    if (href) {
      links.push({
        title: normalizeText($el.text()),
        url: href,
      });
    }
  });

  const topRatios = [];
  container.find("#top-ratios li").each((_, el) => {
    const $el = $(el);
    const name = normalizeText($el.find(".name").first().text());
    const valueNode = $el.find(".value").first();
    const rawValue = normalizeText(valueNode.text());
    const numericValue = normalizeText(valueNode.find(".number").first().text());
    const value = numericValue || rawValue;
    if (name) topRatios.push({ name, value: value || null });
  });

  return {
    company_name: companyName || null,
    about: about || null,
    key_points: keyPoints || null,
    links,
    top_ratios: topRatios,
  };
};

const extractProsCons = ($section, $) => {
  const pros = [];
  const cons = [];

  $section.find(".pros ul li").each((_, el) => {
    pros.push(normalizeText($(el).text()));
  });
  $section.find(".cons ul li").each((_, el) => {
    cons.push(normalizeText($(el).text()));
  });

  return { pros, cons };
};

const extractTablesFromSection = ($section, $) => {
  const tables = [];

  $section.find("table").each((_, table) => {
    const $table = $(table);
    const tableClass = normalizeText($table.attr("class") || "");
    let headers = [];
    let title = null;
    let labelValueMode = false;

    const thead = $table.find("thead").first();
    if (thead.length) {
      headers = thead
        .find("th")
        .map((_, th) => normalizeText($(th).text()))
        .get();
      if (headers.length && headers[0] === "") headers[0] = "label";
    }

    const rows = [];
    const tbody = $table.find("tbody").first().length
      ? $table.find("tbody").first()
      : $table;
    const trList = tbody.find("tr").toArray();

    let idx = 0;
    while (idx < trList.length) {
      const tr = trList[idx];
      const $tr = $(tr);
      const ths = $tr.find("th");

      if (!headers.length && ths.length) {
        headers = ths.map((_, th) => normalizeText($(th).text())).get();
        if (headers.length && headers[0] === "") headers[0] = "label";
        idx += 1;
        continue;
      }

      const cells = $tr
        .find("th, td")
        .map((_, cell) => normalizeText($(cell).text()))
        .get();

      if (!cells.length) {
        idx += 1;
        continue;
      }

      if (idx === 0 && cells.length === 1) {
        title = cells[0];
        idx += 1;
        continue;
      }

      if (!headers.length) {
        if (cells.length === 2) {
          headers = ["label", "value"];
          labelValueMode = true;
        } else {
          headers = cells.map((_, i) => `col_${i + 1}`);
        }
      }

      if (headers.length && headers[0] === "") headers[0] = "label";

      // Handle 2-column key/value cards (e.g. "10 Years:" -> "21%").
      // Some cards define a single <th colspan="2"> title row, which leaves
      // headers as ["Compounded Sales Growth"] while data rows still have 2 cells.
      if (
        cells.length === 2 &&
        headers.length === 1 &&
        headers[0] &&
        headers[0] !== "label"
      ) {
        title = title || headers[0];
      }

      let row;
      if (
        cells.length === 2 &&
        (
          labelValueMode ||
          headers.join() === "label,value" ||
          (headers.length === 1 && headers[0] && headers[0] !== "label")
        )
      ) {
        row = { label: cells[0], value: cells[1] };
      } else {
        row = headers.reduce((acc, key, i) => {
          acc[key] = cells[i] !== undefined ? cells[i] : "";
          return acc;
        }, {});
      }

      const hasToggle =
        $tr.find("button").length > 0 || $tr.find("span.blue-icon").length > 0;

      if (hasToggle && cells.length) {
        row[headers[0]] = row[headers[0]]?.replace(/\+$/, "").trim();
      }

      if (hasToggle && idx + 1 < trList.length) {
        const children = [];
        let lookahead = idx + 1;
        while (lookahead < trList.length) {
          const cand = trList[lookahead];
          const $cand = $(cand);
          const candCells = $cand
            .find("th, td")
            .map((_, cell) => normalizeText($(cell).text()))
            .get();

          if (!candCells.length) {
            lookahead += 1;
            continue;
          }

          const candFirst = $cand.find("td.text").first();
          const candStyle = candFirst.attr("style") || "";
          const candClass = normalizeText($cand.attr("class") || "");
          const candHasToggle =
            $cand.find("button").length > 0 ||
            $cand.find("span.blue-icon").length > 0;
          const isIndented =
            candStyle.includes("padding-left") ||
            candClass.includes("indent") ||
            candClass.includes("sub") ||
            candClass.includes("child");

          if (candHasToggle || !isIndented) break;

          const childRow = headers.reduce((acc, key, i) => {
            acc[key] = candCells[i] !== undefined ? candCells[i] : "";
            return acc;
          }, {});
          children.push(childRow);
          lookahead += 1;
        }

        if (children.length) {
          row.children = children;
          idx = lookahead - 1;
        }
      }

      rows.push(row);
      idx += 1;
    }

    tables.push({ title, headers, rows, table_class: tableClass });
  });

  return tables;
};

const extractAnnouncements = ($section, $) => {
  const tabRoot = $section.find("#company-announcements-tab").first();
  if (!tabRoot.length) {
    return { title: "Announcements", items: [], all_link: null };
  }

  const allLink = tabRoot.find(".options a.button").attr("href") || null;

  const items = [];
  tabRoot.find("ul.list-links li").each((_, li) => {
    const $li = $(li);
    const a = $li.find("a").first();
    if (!a.length) return;
    const subtitle = normalizeText(a.find(".smaller").first().text());
    items.push({
      title: normalizeText(a.clone().children().remove().end().text()),
      subtitle: subtitle || null,
      url: a.attr("href") || null,
    });
  });

  return {
    title: "Announcements",
    items,
    all_link: allLink,
  };
};

const extractSimpleListCard = ($section, $, selector, title) => {
  const container = $section.find(selector).first();
  if (!container.length) return { title, items: [] };
  const items = [];
  container.find("ul.list-links li a").each((_, a) => {
    const $a = $(a);
    const subtitle = normalizeText($a.find(".smaller").first().text());
    items.push({
      title: normalizeText($a.clone().children().remove().end().text()),
      subtitle: subtitle || null,
      url: $a.attr("href") || null,
    });
  });
  return { title, items };
};

const extractConcalls = ($section, $) => {
  const container = $section.find(".documents.concalls").first();
  if (!container.length) return { title: "Concalls", items: [] };

  const items = [];
  container.find("ul.list-links > li").each((_, li) => {
    const $li = $(li);
    const label = normalizeText($li.find("div.nowrap").first().text());
    const links = [];
    let aiSummary = null;

    $li.find(".concall-link").each((__, el) => {
      const $el = $(el);
      const text = normalizeText($el.text());
      if ($el.is("a")) {
        const href = $el.attr("href");
        if (href) links.push({ title: text, url: href });
      } else if ($el.is("button") && $el.attr("data-url")) {
        aiSummary = {
          title: $el.attr("data-title") || text,
          url: $el.attr("data-url"),
        };
      }
    });

    items.push({
      label: label || null,
      links,
      ai_summary: aiSummary,
    });
  });

  return { title: "Concalls", items };
};

const pickMainTable = (tables) => {
  if (!tables || !tables.length) return null;
  return [...tables].sort(
    (a, b) => (b.headers?.length || 0) - (a.headers?.length || 0),
  )[0];
};

const pickOtherTables = (tables, mainTable) => {
  if (!tables || !tables.length) return [];
  return tables.filter((t) => t !== mainTable);
};

const extractSectionHtml = ($, selector) => {
  const node = $(selector).first();
  return node.length ? node : null;
};

const extractPeerCompanyFromDom = ($cell) => {
  const link = $cell.find("a").first();
  const url = link.attr("href") || null;
  const linkText = normalizeText(link.text());
  const badgeNode = $cell.find(".badge, .tag, .pill, .sub-label, .font-size-11, span.ink-600, small").first();
  const badge = badgeNode.length ? normalizeText(badgeNode.text()) : null;
  const summaryParts = [];
  $cell.find("p, .commentary, .peer-summary, .ink-700, .description").each((_, el) => {
    const t = normalizeText($(el).text());
    if (t && t !== linkText && t !== badge) summaryParts.push(t);
  });
  if (linkText) {
    let summary = summaryParts.join(" ").trim() || null;
    if (!summary) {
      const fullText = normalizeText($cell.text());
      let leftover = fullText.replace(linkText, "").trim();
      if (badge) leftover = leftover.replace(badge, "").trim();
      if (leftover && leftover.length > 3) summary = leftover;
    }
    return { name: linkText, badge: badge || null, summary, url };
  }
  return { name: normalizeText($cell.text()), badge: null, summary: null, url: null };
};

const extractPeersSection = ($section, $) => {
  const $table = $section.find("table").first();
  if (!$table.length) return null;
  const tableClass = normalizeText($table.attr("class") || "");
  const headerCells = $table.find("thead th").toArray();
  const rawHeaders = headerCells.length
    ? headerCells.map((th) => {
        const $th = $(th);
        const tooltip = normalizeText($th.attr("data-tooltip") || $th.attr("title") || "");
        const text = normalizeText($th.text());
        return tooltip && !text.includes(tooltip) ? `${text} ${tooltip}` : text;
      })
    : $table.find("tbody tr").first().find("th").toArray().map((th) => normalizeText($(th).text()));
  if (!rawHeaders.length) return null;

  const columns = rawHeaders.map((h, i) => parsePeerHeader(h, i));
  const sectorLabel = normalizeText(rawHeaders[0]) || null;
  const firstStdIdx = columns.findIndex((c) => c.isStandard);
  const stdColumns = firstStdIdx >= 0 ? columns.slice(firstStdIdx) : [];
  const kpiColumns = firstStdIdx > 1 ? columns.slice(1, firstStdIdx) : [];
  const stdCount = stdColumns.length;
  const primaryPeers = [];
  const otherPeers = [];
  let inOtherSection = false;

  const trList = $table.find("tbody tr").toArray();
  for (const tr of trList) {
    const $tr = $(tr);
    if ($tr.find("th").length && !$tr.find("td").length) {
      if (isOtherSimilarMarker(normalizeText($tr.text()))) inOtherSection = true;
      continue;
    }
    const $cells = $tr.find("td").toArray();
    if (!$cells.length) continue;
    if ($cells.length === 1 && isOtherSimilarMarker(normalizeText($tr.text()))) {
      inOtherSection = true;
      continue;
    }
    const cellNodes = [];
    let sawOtherMarker = false;
    for (const td of $cells) {
      const $td = $(td);
      if (isOtherSimilarMarker(normalizeText($td.text()))) {
        sawOtherMarker = true;
        inOtherSection = true;
        continue;
      }
      cellNodes.push($td);
    }
    if (!cellNodes.length) continue;
    const company = extractPeerCompanyFromDom(cellNodes[0]);
    if (!company.name) continue;
    const cellTexts = cellNodes.slice(1).map(($td) => normalizeText($td.text()));
    const nonEmptyTrailing = cellTexts.filter((v) => v && v !== "-" && v !== "—").length;
    const isOtherRow = inOtherSection || sawOtherMarker || (kpiColumns.length > 0 && stdCount > 0 && cellTexts.length <= stdCount && nonEmptyTrailing <= stdCount);
    if (isOtherRow && stdCount > 0) {
      inOtherSection = true;
      const stdValues = cellTexts.slice(0, stdCount).map((v) => (!v || v === "—" ? null : v));
      otherPeers.push({
        name: company.name,
        url: company.url,
        standard: normalizeStandardMap(stdColumns, stdValues),
        standard_values: stdColumns.map((_, i) => stdValues[i] ?? null),
      });
      continue;
    }
    const kpis = kpiColumns.map((col, idx) => {
      const $td = cellNodes[1 + idx];
      const parsed = parsePeerKpiCell($td ? normalizeText($td.text()) : "");
      return { key: col.key, label: col.label, unit: col.unit, tooltip: col.tooltip, value: parsed.value, subtitle: parsed.subtitle, sourceDate: parsed.sourceDate };
    });
    const stdStart = firstStdIdx > 0 ? firstStdIdx - 1 : 0;
    const stdSlice = cellTexts.slice(stdStart, stdStart + stdCount).map((v) => (!v || v === "—" ? null : v));
    const stdValues = stdColumns.map((_, i) => stdSlice[i] ?? null);
    primaryPeers.push({
      name: company.name,
      badge: company.badge,
      summary: company.summary,
      url: company.url,
      kpis,
      standard: normalizeStandardMap(stdColumns, stdValues),
      standard_values: stdValues,
    });
  }

  const shortHeaders = columns.map((c) => c.label);
  const headerTooltips = columns.map((c) => c.tooltip || c.label);
  const alignedRows = [
    ...primaryPeers.map((p) => [p.name, ...p.kpis.map((k) => k.value ?? ""), ...p.standard_values.map((v) => v ?? "")]),
    ...otherPeers.map((p) => [p.name, ...kpiColumns.map(() => ""), ...p.standard_values.map((v) => v ?? "")]),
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
    main_table: { title: "Peers", headers: shortHeaders, rows: alignedRows, table_class: tableClass || null },
  };
};
const analyzeScreenerHtmlRendered = async (url, options = {}) => {
  const html = await fetchHtmlRendered(url, options);
  let $;
  try {
    $ = cheerio.load(html);
  } catch (err) {
    throw new Error(`Cheerio load failed: ${err?.message || err}`);
  }
  if (typeof $ !== "function") {
    throw new Error("Cheerio instance not initialized");
  }

  const analysisSection = extractSectionHtml($, "#analysis");
  const peersSection = extractSectionHtml($, "#peers");
  const quartersSection = extractSectionHtml($, "#quarters");
  const profitLossSection = extractSectionHtml($, "#profit-loss");
  const balanceSheetSection = extractSectionHtml($, "#balance-sheet");
  const cashFlowSection = extractSectionHtml($, "#cash-flow");
  const ratiosSection = extractSectionHtml($, "#ratios");
  const shareholdingSection = extractSectionHtml($, "#shareholding");
  const documentsSection = extractSectionHtml($, "#documents");

  const peersStructured = peersSection ? extractPeersSection(peersSection, $) : null;
  const quartersTables = quartersSection ? extractTablesFromSection(quartersSection, $) : [];
  const profitLossTables = profitLossSection ? extractTablesFromSection(profitLossSection, $) : [];
  const balanceTables = balanceSheetSection ? extractTablesFromSection(balanceSheetSection, $) : [];
  const cashFlowTables = cashFlowSection ? extractTablesFromSection(cashFlowSection, $) : [];
  const ratiosTables = ratiosSection ? extractTablesFromSection(ratiosSection, $) : [];
  const shareholdingTables = shareholdingSection ? extractTablesFromSection(shareholdingSection, $) : [];

  const quartersMain = pickMainTable(quartersTables);
  const profitLossMain = pickMainTable(profitLossTables);
  const balanceMain = pickMainTable(balanceTables);
  const cashFlowMain = pickMainTable(cashFlowTables);
  const ratiosMain = pickMainTable(ratiosTables);
  const shareholdingMain = pickMainTable(shareholdingTables);

  const profitLossOther = pickOtherTables(profitLossTables, profitLossMain);

  return {
    company_info: extractCompanyInfo($),
    analysis: {
      pros_cons: analysisSection ? extractProsCons(analysisSection, $) : { pros: [], cons: [] },
    },
    peers: peersStructured || { main_table: null },
    quarters: {
      main_table: quartersMain || null,
    },
    profit_loss: {
      main_table: profitLossMain || null,
      other_details: profitLossOther,
    },
    balance_sheet: {
      main_table: balanceMain || null,
    },
    cash_flow: {
      main_table: cashFlowMain || null,
    },
    ratios: {
      main_table: ratiosMain || null,
    },
    shareholdings: {
      main_table: shareholdingMain || null,
    },
    documents: documentsSection
      ? {
          announcements: extractAnnouncements(documentsSection, $),
          annual_reports: extractSimpleListCard(
            documentsSection,
            $,
            ".documents.annual-reports",
            "Annual reports",
          ),
          credit_ratings: extractSimpleListCard(
            documentsSection,
            $,
            ".documents.credit-ratings",
            "Credit ratings",
          ),
          concalls: extractConcalls(documentsSection, $),
        }
      : {},
  };
};

module.exports = {
  analyzeScreenerHtmlRendered,
  fetchHtmlRendered,
};
