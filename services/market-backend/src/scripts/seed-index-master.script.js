/* eslint-disable no-console */
require("dotenv").config();
const { pool, dbReady } = require("../config/db");

const classifyIndexCategory = (symbol, name, exchange) => {
  const sym = String(symbol || "").trim().toUpperCase();
  const nm = String(name || "").trim().toUpperCase();
  const text = `${sym} ${nm}`;

  if (exchange === "NSE" && (sym === "NIFTY 50" || nm === "NIFTY")) return "BENCHMARK";
  if (exchange === "BSE" && (sym === "SENSEX" || nm === "SENSEX")) return "BENCHMARK";
  if (/INDIA\s*VIX/.test(text)) return "VOLATILITY";

  if (
    exchange === "NSE" &&
    /\b(NIFTY\s*(100|200|500|NEXT\s*50|MIDCAP\s*(50|100|150)|SMLCAP\s*(100|250)|SMALLCAP\s*(100|250))|NIFTY100|NIFTY200)\b/.test(
      text,
    )
  ) {
    return "BROAD_MARKET";
  }

  if (exchange === "BSE" && /^(BSE100|BSE200|BSE500|DOL100|DOL200|MIDCAP)$/.test(sym)) {
    return "BROAD_MARKET";
  }

  return "SECTORAL";
};

async function seedIndexMaster(db = pool, { markRawApproved = true } = {}) {
  const { rows: rawIndices } = await db.query(`
    SELECT id, token, symbol, name, UPPER(exch_seg) AS exchange
    FROM public.rawstocks
    WHERE UPPER(exch_seg) IN ('NSE', 'BSE')
      AND UPPER(COALESCE(instrumenttype, '')) = 'AMXIDX'
      AND NULLIF(TRIM(token), '') IS NOT NULL
    ORDER BY UPPER(exch_seg) ASC, symbol ASC
  `);

  if (!rawIndices.length) {
    console.log("[seed-index-master] No AMXIDX spot indices found in rawstocks.");
    return { totalRaw: 0, upserted: 0, approvedRaw: 0 };
  }

  let upserted = 0;
  const rawIds = [];

  for (const row of rawIndices) {
    const category = classifyIndexCategory(row.symbol, row.name, row.exchange);
    await db.query(
      `
        INSERT INTO public.index_master (
          symbol, name, exchange, token, raw_stock_id, category, is_active, updated_at
        )
        VALUES ($1, $2, $3, $4, $5, $6, TRUE, NOW())
        ON CONFLICT (exchange, symbol) DO UPDATE SET
          name = EXCLUDED.name,
          token = EXCLUDED.token,
          raw_stock_id = EXCLUDED.raw_stock_id,
          category = EXCLUDED.category,
          is_active = TRUE,
          updated_at = NOW()
      `,
      [
        String(row.symbol).trim(),
        String(row.name || row.symbol).trim(),
        row.exchange,
        String(row.token).trim(),
        Number(row.id),
        category,
      ],
    );
    rawIds.push(Number(row.id));
    upserted += 1;
  }

  let approvedRaw = 0;
  if (markRawApproved && rawIds.length) {
    const upd = await db.query(
      `
        UPDATE public.rawstocks
        SET status = 'approved'
        WHERE id = ANY($1::bigint[])
          AND status IS DISTINCT FROM 'approved'
      `,
      [rawIds],
    );
    approvedRaw = upd.rowCount || 0;
  }

  const { rows: summary } = await db.query(`
    SELECT exchange, category, COUNT(*)::int AS cnt
    FROM public.index_master
    GROUP BY 1, 2
    ORDER BY 1, 2
  `);

  return { totalRaw: rawIndices.length, upserted, approvedRaw, breakdown: summary };
}

if (require.main === module) {
  dbReady
    .then(() => seedIndexMaster(pool))
    .then((res) => {
      console.log("[seed-index-master] Done:", JSON.stringify(res, null, 2));
    })
    .catch((err) => {
      console.error("[seed-index-master] Failed:", err?.message || err);
      process.exitCode = 1;
    })
    .finally(async () => {
      try {
        await pool.end();
      } catch (_) {}
      process.exit(process.exitCode || 0);
    });
}

module.exports = { seedIndexMaster, classifyIndexCategory };
