require("dotenv").config();
const { pool, dbReady } = require("../config/db");
const { classifyScrip, isBseMfPlanSymbol } = require("../utils/scripClassifier");
const {
  EXCLUDED_BSE_GROUPS,
  loadBseMaps,
} = require("../utils/exchangeLists.util");

async function run() {
  await dbReady;
  const { byCode: bseMap } = loadBseMaps();
  console.log(`Loaded ${bseMap.size} rows from BSE Equity.csv`);

  const { rows } = await pool.query(`
    SELECT id, token, symbol, name, exch_seg, instrumenttype, status
    FROM rawstocks
    ORDER BY id ASC
  `);

  const batchSize = 2000;
  let updated = 0;
  let rejectedInactiveBse = 0;

  for (let i = 0; i < rows.length; i += batchSize) {
    const slice = rows.slice(i, i + batchSize);
    const ids = [];
    const assetClasses = [];
    const seriesArr = [];
    const tradables = [];
    const statuses = [];

    for (const r of slice) {
      const bseMeta = r.exch_seg === "BSE" && r.token ? bseMap.get(r.token) || null : null;
      const classified = classifyScrip({
        token: r.token,
        symbol: r.symbol,
        name: r.name,
        exchSeg: r.exch_seg,
        instrumentType: r.instrumenttype,
        bseMeta,
      });

      let isTradable = classified.isTradableCandidate;
      let nextStatus = r.status;

      if (bseMeta) {
        const isBadStatus = bseMeta.status && bseMeta.status.toLowerCase() !== "active";
        const isNonEquity = bseMeta.inst && bseMeta.inst.toLowerCase() !== "equity";
        const isBadGroup = EXCLUDED_BSE_GROUPS.has(bseMeta.group);
        const isMfPlan = isBseMfPlanSymbol(r.symbol, bseMeta);

        if (isBadStatus || isNonEquity || isBadGroup || isMfPlan) {
          isTradable = false;
          if (nextStatus !== "approved") {
            nextStatus = "rejected";
            rejectedInactiveBse += 1;
          }
        }
      }

      if (!isTradable && nextStatus === "rejected" && classified.assetClass !== "EQUITY") {
        // restore non-equity debt/index rows to pending cleanly
        nextStatus = "pending";
      }

      ids.push(Number(r.id));
      assetClasses.push(classified.assetClass);
      seriesArr.push(classified.series);
      tradables.push(isTradable);
      statuses.push(nextStatus);
    }

    await pool.query(
      `
        UPDATE rawstocks AS r
        SET
          asset_class = v.asset_class,
          series = v.series,
          is_tradable_candidate = v.is_tradable_candidate,
          status = v.status
        FROM unnest(
          $1::bigint[],
          $2::text[],
          $3::text[],
          $4::boolean[],
          $5::text[]
        ) AS v(id, asset_class, series, is_tradable_candidate, status)
        WHERE r.id = v.id
      `,
      [ids, assetClasses, seriesArr, tradables, statuses],
    );

    updated += slice.length;
    if (updated % 20_000 === 0 || updated === rows.length) {
      console.log(`Reclassified ${updated} / ${rows.length} rawstocks`);
    }
  }

  console.log(
    `Done! Reclassified=${updated}, auto-rejected BSE delisted/suspended/Z-group=${rejectedInactiveBse}`,
  );
}

run()
  .catch((err) => {
    console.error("reclassify-rawstocks failed:", err?.message || err);
    process.exitCode = 1;
  })
  .finally(async () => {
    try {
      await pool.end();
    } catch (_) {}
  });
