/* eslint-disable no-console */
require("dotenv").config();
const { Client } = require("pg");
const { pool, dbReady } = require("../config/db");

const CHILD_TABLES = [
  "stock_fundamental_overview",
  "stock_fundamental_quarterly_results",
  "stock_fundamental_profit_loss_periods",
  "stock_fundamental_balance_sheet_periods",
  "stock_fundamental_cash_flow_periods",
  "stock_fundamental_ratios_periods",
  "stock_fundamental_shareholding_periods",
];

const argv = process.argv.slice(2);
const readArg = (name, fallback = null) => {
  const prefix = `--${name}=`;
  const hit = argv.find((a) => a.startsWith(prefix));
  return hit ? hit.slice(prefix.length).trim() : fallback;
};
const hasFlag = (name) =>
  argv.includes(`--${name}`) || argv.includes(`--${name}=true`);

const SOURCE_DB = readArg("source-db", "stockmarket");
const INCLUDE_FAILED = hasFlag("include-failed");
const DRY_RUN = hasFlag("dry-run");
const OVERWRITE = hasFlag("overwrite");

const buildSourceUrl = (sourceDb) => {
  const base = process.env.PG_DATABASE_URL;
  if (!base) throw new Error("PG_DATABASE_URL is required");
  const url = new URL(base);
  const targetDb = decodeURIComponent(url.pathname.replace(/^\//, ""));
  if (targetDb === sourceDb) {
    throw new Error(`Source DB (${sourceDb}) and target DB (${targetDb}) cannot be identical`);
  }
  url.pathname = `/${encodeURIComponent(sourceDb)}`;
  return { sourceUrl: url.toString(), targetDb };
};

const getSharedColumns = async (srcClient, dstClient, tableName, exclude = ["id"]) => {
  const q = `
    SELECT column_name, data_type
    FROM information_schema.columns
    WHERE table_schema = 'public' AND table_name = $1
    ORDER BY ordinal_position
  `;
  const [srcRes, dstRes] = await Promise.all([
    srcClient.query(q, [tableName]),
    dstClient.query(q, [tableName]),
  ]);
  const dstMap = new Map(dstRes.rows.map((r) => [r.column_name, r.data_type]));
  const exclSet = new Set(exclude);
  return srcRes.rows
    .filter((r) => dstMap.has(r.column_name) && !exclSet.has(r.column_name))
    .map((r) => ({ name: r.column_name, dataType: dstMap.get(r.column_name) }));
};

const serializeValueForPg = (value, dataType) => {
  if (value === null || value === undefined) return null;
  if (dataType === "json" || dataType === "jsonb") {
    return typeof value === "string" ? value : JSON.stringify(value);
  }
  return value;
};

const quoteIdent = (ident) => `"${String(ident).replace(/"/g, "\"\"")}"`;

const insertRemappedRows = async (dstClient, tableName, colDefs, rows, overrideMapFn) => {
  if (!rows.length) return 0;
  const colListSql = colDefs.map((c) => quoteIdent(c.name)).join(", ");
  const placeholders = colDefs.map((_, i) => `$${i + 1}`).join(", ");
  const sql = `INSERT INTO public.${quoteIdent(tableName)} (${colListSql}) VALUES (${placeholders})`;

  let inserted = 0;
  for (const row of rows) {
    const mapped = overrideMapFn(row);
    const values = colDefs.map((c) => serializeValueForPg(mapped[c.name], c.dataType));
    await dstClient.query(sql, values);
    inserted += 1;
  }
  return inserted;
};

async function run() {
  await dbReady;
  const { sourceUrl, targetDb } = buildSourceUrl(SOURCE_DB);
  const srcClient = new Client({ connectionString: sourceUrl });
  await srcClient.connect();

  try {
    console.log(
      `[copy-screener] source=${SOURCE_DB} -> target=${targetDb} | includeFailed=${INCLUDE_FAILED} | overwrite=${OVERWRITE} | dryRun=${DRY_RUN}`,
    );

    const statuses = INCLUDE_FAILED
      ? ["VALID", "FAILED_NO_RETRY"]
      : ["VALID"];

    const { rows: srcMasters } = await srcClient.query(
      `
        SELECT
          id,
          UPPER(exchange) AS exchange,
          TRIM(token) AS token,
          symbol,
          screener_status,
          screener_url,
          market_cap_cr,
          market_cap_category
        FROM public.stock_master
        WHERE UPPER(COALESCE(screener_status, '')) = ANY($1::text[])
          AND NULLIF(TRIM(token), '') IS NOT NULL
      `,
      [statuses],
    );

    const { rows: dstMasters } = await pool.query(`
      SELECT
        sm.id AS master_id,
        a.id AS active_stock_id,
        UPPER(sm.exchange) AS exchange,
        TRIM(sm.token) AS token,
        sm.screener_status
      FROM public.stock_master sm
      INNER JOIN public.active_stock a ON a.master_id = sm.id
      WHERE NULLIF(TRIM(sm.token), '') IS NOT NULL
    `);

    const dstByExTok = new Map(
      dstMasters.map((r) => [`${r.exchange}:${r.token}`, r]),
    );

    const matchedPairs = [];
    let unmatched = 0;
    let skippedAlreadyValid = 0;

    for (const src of srcMasters) {
      const dst = dstByExTok.get(`${src.exchange}:${src.token}`);
      if (!dst) {
        unmatched += 1;
        continue;
      }
      if (!OVERWRITE && String(dst.screener_status || "").toUpperCase() === "VALID") {
        skippedAlreadyValid += 1;
        continue;
      }
      matchedPairs.push({ src, dst });
    }

    console.log(
      `[copy-screener] sourceCandidates=${srcMasters.length} | matchedToCopy=${matchedPairs.length} | skippedAlreadyValid=${skippedAlreadyValid} | unmatched=${unmatched}`,
    );

    if (DRY_RUN || !matchedPairs.length) {
      console.log("[copy-screener] Nothing written (dry-run or 0 matched candidates).");
      return;
    }

    const snapCols = await getSharedColumns(srcClient, pool, "stock_screener_fundamentals", [
      "id",
      "master_id",
      "active_stock_id",
    ]);
    const childColsMap = new Map();
    for (const tbl of CHILD_TABLES) {
      const cols = await getSharedColumns(srcClient, pool, tbl, [
        "id",
        "master_id",
        "active_stock_id",
        "snapshot_id",
      ]);
      childColsMap.set(tbl, cols);
    }

    const stats = {
      validCopied: 0,
      failedCopied: 0,
      snapshotsUpserted: 0,
      children: Object.fromEntries(CHILD_TABLES.map((t) => [t, 0])),
    };

    const dstClient = await pool.connect();
    try {
      await dstClient.query("BEGIN");

      for (const { src, dst } of matchedPairs) {
        const srcMasterId = Number(src.id);
        const dstMasterId = Number(dst.master_id);
        const dstActiveId = Number(dst.active_stock_id);
        const status = String(src.screener_status || "").toUpperCase();

        if (status === "VALID") {
          const { rows: srcSnaps } = await srcClient.query(
            `SELECT * FROM public.stock_screener_fundamentals WHERE master_id = $1 LIMIT 1`,
            [srcMasterId],
          );
          const srcSnap = srcSnaps[0] || null;

          let dstSnapshotId = null;
          if (srcSnap) {
            const setCols = snapCols
              .map((c, idx) => `${quoteIdent(c.name)} = $${idx + 3}`)
              .join(", ");
            const existingSnap = await dstClient.query(
              `SELECT id FROM public.stock_screener_fundamentals WHERE master_id = $1 LIMIT 1`,
              [dstMasterId],
            );

            if (existingSnap.rowCount > 0) {
              const vals = [
                dstMasterId,
                dstActiveId,
                ...snapCols.map((c) => serializeValueForPg(srcSnap[c.name], c.dataType)),
              ];
              const upd = await dstClient.query(
                `
                  UPDATE public.stock_screener_fundamentals
                  SET active_stock_id = $2, ${setCols}
                  WHERE master_id = $1
                  RETURNING id
                `,
                vals,
              );
              dstSnapshotId = Number(upd.rows[0].id);
            } else {
              const allCols = [
                { name: "master_id", dataType: "bigint" },
                { name: "active_stock_id", dataType: "bigint" },
                ...snapCols,
              ];
              const vals = [
                dstMasterId,
                dstActiveId,
                ...snapCols.map((c) => serializeValueForPg(srcSnap[c.name], c.dataType)),
              ];
              const ins = await dstClient.query(
                `
                  INSERT INTO public.stock_screener_fundamentals (${allCols.map((c) => quoteIdent(c.name)).join(", ")})
                  VALUES (${allCols.map((_, idx) => `$${idx + 1}`).join(", ")})
                  RETURNING id
                `,
                vals,
              );
              dstSnapshotId = Number(ins.rows[0].id);
            }
            stats.snapshotsUpserted += 1;
          }

          for (const tbl of CHILD_TABLES) {
            await dstClient.query(
              `DELETE FROM public.${quoteIdent(tbl)} WHERE master_id = $1`,
              [dstMasterId],
            );
            const { rows: srcChildRows } = await srcClient.query(
              `SELECT * FROM public.${quoteIdent(tbl)} WHERE master_id = $1`,
              [srcMasterId],
            );
            if (!srcChildRows.length) continue;

            const dataCols = childColsMap.get(tbl);
            const allCols = [
              { name: "master_id", dataType: "bigint" },
              { name: "active_stock_id", dataType: "bigint" },
              { name: "snapshot_id", dataType: "bigint" },
              ...dataCols,
            ];
            const count = await insertRemappedRows(
              dstClient,
              tbl,
              allCols,
              srcChildRows,
              (row) => ({
                ...row,
                master_id: dstMasterId,
                active_stock_id: dstActiveId,
                snapshot_id: dstSnapshotId,
              }),
            );
            stats.children[tbl] += count;
          }

          stats.validCopied += 1;
        } else {
          stats.failedCopied += 1;
        }

        await dstClient.query(
          `
            UPDATE public.stock_master
            SET
              screener_status = $2,
              screener_url = COALESCE(NULLIF($3, ''), screener_url),
              market_cap_cr = COALESCE($4, market_cap_cr),
              market_cap_category = COALESCE(NULLIF($5, ''), market_cap_category),
              updated_at = NOW()
            WHERE id = $1
          `,
          [
            dstMasterId,
            status,
            src.screener_url || null,
            src.market_cap_cr ?? null,
            src.market_cap_category || null,
          ],
        );
      }

      await dstClient.query("COMMIT");
    } catch (txErr) {
      await dstClient.query("ROLLBACK");
      throw txErr;
    } finally {
      dstClient.release();
    }

    console.log("[copy-screener] Completed:", JSON.stringify(stats, null, 2));
  } finally {
    await srcClient.end();
  }
}

run()
  .catch((err) => {
    console.error("[copy-screener] Failed:", err?.message || err);
    process.exitCode = 1;
  })
  .finally(async () => {
    try {
      await pool.end();
    } catch (_) {}
    process.exit(process.exitCode || 0);
  });
