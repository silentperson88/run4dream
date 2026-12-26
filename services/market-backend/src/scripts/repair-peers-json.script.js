/* eslint-disable no-console */
require("dotenv").config();
const { pool, dbReady } = require("../config/db");
const { normalizeLegacyPeersTable } = require("../utils/screenerPeers.util");

const argv = process.argv.slice(2);
const DRY_RUN = argv.includes("--dry-run");

async function run() {
  await dbReady;

  const { rows } = await pool.query(`
    SELECT f.id, f.master_id, sm.symbol, f.peers
    FROM public.stock_screener_fundamentals f
    INNER JOIN public.stock_master sm ON sm.id = f.master_id
    WHERE f.peers IS NOT NULL
      AND (f.peers->'main_table'->'rows') IS NOT NULL
    ORDER BY f.id ASC
  `);

  console.log(`[repair-peers] Found ${rows.length} rows with peers data (dryRun=${DRY_RUN})`);

  let repaired = 0;
  let withOtherPeers = 0;
  let withPrimaryPeers = 0;

  for (const row of rows) {
    const normalized = normalizeLegacyPeersTable(row.peers);
    if (normalized.primary_peers.length > 0) withPrimaryPeers += 1;
    if (normalized.other_peers.length > 0) withOtherPeers += 1;

    if (!DRY_RUN) {
      await pool.query(
        `UPDATE public.stock_screener_fundamentals SET peers = $2::jsonb, updated_at = NOW() WHERE id = $1`,
        [row.id, JSON.stringify(normalized)],
      );
    }
    repaired += 1;
  }

  console.log("[repair-peers] Summary:", {
    repaired,
    withPrimaryPeers,
    withOtherPeers,
    dryRun: DRY_RUN,
  });
}

run()
  .catch((err) => {
    console.error("[repair-peers] Failed:", err?.message || err);
    process.exitCode = 1;
  })
  .finally(async () => {
    try {
      await pool.end();
    } catch (_) {}
    process.exit(process.exitCode || 0);
  });
