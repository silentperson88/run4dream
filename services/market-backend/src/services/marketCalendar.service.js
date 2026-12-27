const { pool } = require("../config/db");
const { getLastEntry } = require("./token.service");
const { isSameDay } = require("../utils/Mthods.utils");

const IST_TZ = process.env.WAREHOUSE_CRON_TZ || "Asia/Kolkata";
const ISO_DATE_RE = /^\d{4}-\d{2}-\d{2}$/;

const isIsoDate = (value) => {
  const s = String(value || "").trim();
  if (!ISO_DATE_RE.test(s)) return false;
  const d = new Date(`${s}T00:00:00.000Z`);
  return !Number.isNaN(d.getTime()) && d.toISOString().slice(0, 10) === s;
};

const getIstNowParts = (now = new Date()) => {
  const fmt = new Intl.DateTimeFormat("en-CA", {
    timeZone: IST_TZ,
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
    weekday: "short",
    hour12: false,
  });
  const parts = fmt.formatToParts(now).reduce((acc, p) => {
    if (p.type !== "literal") acc[p.type] = p.value;
    return acc;
  }, {});

  const hour = Number(parts.hour === "24" ? 0 : parts.hour || 0);
  const minute = Number(parts.minute || 0);
  const dateIso = `${parts.year}-${parts.month}-${parts.day}`;
  const weekdayMap = { Sun: 0, Mon: 1, Tue: 2, Wed: 3, Thu: 4, Fri: 5, Sat: 6 };
  const weekday = weekdayMap[parts.weekday] ?? new Date(`${dateIso}T00:00:00.000Z`).getUTCDay();

  return {
    dateIso,
    hour,
    minute,
    totalMinutes: hour * 60 + minute,
    weekday,
    weekdayName: parts.weekday || "",
  };
};

const addDaysIso = (isoDate, days) => {
  const d = new Date(`${isoDate}T00:00:00.000Z`);
  d.setUTCDate(d.getUTCDate() + Number(days));
  return d.toISOString().slice(0, 10);
};

const getWeekdayLabel = (isoDate) => {
  const d = new Date(`${isoDate}T00:00:00.000Z`);
  const names = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];
  const months = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
  return `${names[d.getUTCDay()]} ${d.getUTCDate()} ${months[d.getUTCMonth()]}`;
};

const isWeekendIso = (isoDate) => {
  const day = new Date(`${isoDate}T00:00:00.000Z`).getUTCDay();
  return day === 0 || day === 6;
};

const getUpcomingWeekdays = (count = 7, startIso = null) => {
  const base = startIso && isIsoDate(startIso) ? startIso : getIstNowParts().dateIso;
  const out = [];
  let cursor = base;
  while (out.length < count) {
    if (!isWeekendIso(cursor)) {
      out.push({
        dateIso: cursor,
        label: getWeekdayLabel(cursor),
      });
    }
    cursor = addDaysIso(cursor, 1);
  }
  return out;
};

const getHolidayByDate = async (isoDate, db = pool) => {
  if (!isIsoDate(isoDate)) return null;
  const { rows } = await db.query(
    `
      SELECT id, holiday_date::text AS holiday_date, reason, source, created_by, created_at
      FROM public.market_holidays
      WHERE holiday_date = $1::date
      LIMIT 1
    `,
    [isoDate],
  );
  return rows[0] || null;
};

const addHoliday = async ({ dateIso, reason = "Market Holiday", source = "telegram", createdBy = null }, db = pool) => {
  if (!isIsoDate(dateIso)) {
    throw new Error(`Invalid date "${dateIso}". Use YYYY-MM-DD format.`);
  }
  const cleanReason = String(reason || "Market Holiday").trim().slice(0, 160) || "Market Holiday";
  const { rows } = await db.query(
    `
      INSERT INTO public.market_holidays (holiday_date, reason, source, created_by)
      VALUES ($1::date, $2, $3, $4)
      ON CONFLICT (holiday_date) DO UPDATE SET
        reason = EXCLUDED.reason,
        source = EXCLUDED.source,
        created_by = EXCLUDED.created_by
      RETURNING id, holiday_date::text AS holiday_date, reason, source, created_by, created_at
    `,
    [dateIso, cleanReason, String(source || "telegram").slice(0, 40), createdBy ? String(createdBy).slice(0, 64) : null],
  );
  return rows[0];
};

const removeHoliday = async (dateIso, db = pool) => {
  if (!isIsoDate(dateIso)) {
    throw new Error(`Invalid date "${dateIso}". Use YYYY-MM-DD format.`);
  }
  const { rowCount } = await db.query(
    `DELETE FROM public.market_holidays WHERE holiday_date = $1::date`,
    [dateIso],
  );
  return rowCount > 0;
};

const listUpcomingHolidays = async (limit = 20, db = pool) => {
  const todayIso = getIstNowParts().dateIso;
  const { rows } = await db.query(
    `
      SELECT id, holiday_date::text AS holiday_date, reason, source, created_by
      FROM public.market_holidays
      WHERE holiday_date >= $1::date
      ORDER BY holiday_date ASC
      LIMIT $2
    `,
    [todayIso, Math.max(1, Math.min(100, Number(limit) || 20))],
  );
  return rows;
};

const getDayStatus = async (isoDate = null, db = pool) => {
  const target = isoDate && isIsoDate(isoDate) ? isoDate : getIstNowParts().dateIso;
  const weekend = isWeekendIso(target);
  const holiday = await getHolidayByDate(target, db);
  return {
    dateIso: target,
    label: getWeekdayLabel(target),
    isWeekend: weekend,
    isHoliday: Boolean(holiday),
    holidayReason: holiday?.reason || null,
    isTradingDay: !weekend && !holiday,
  };
};

// Standard NSE/BSE cash session: 09:15 IST to 15:35 IST (small buffer for closing candle)
const isWithinTradingWindow = (parts = getIstNowParts()) =>
  parts.totalMinutes >= 9 * 60 + 15 && parts.totalMinutes <= 15 * 60 + 35;

const checkTodayAngelToken = async () => {
  const loginData = await getLastEntry();
  if (!loginData) {
    return { isOnline: false, reason: "NO_TOKEN", generatedAt: null, expiryTime: null };
  }

  const now = Date.now();
  const generatedAt = loginData.generated_at ? new Date(loginData.generated_at).getTime() : 0;
  const expiryAt = loginData.expiry_time ? new Date(loginData.expiry_time).getTime() : 0;
  const isToday = generatedAt > 0 && isSameDay(generatedAt, now);
  const isExpired = !isToday || (expiryAt > 0 && now > expiryAt);

  if (isExpired) {
    return {
      isOnline: false,
      reason: isToday ? "EXPIRED" : "STALE_PREVIOUS_DAY",
      generatedAt: loginData.generated_at || null,
      expiryTime: loginData.expiry_time || null,
    };
  }

  return {
    isOnline: true,
    reason: "ACTIVE",
    generatedAt: loginData.generated_at || null,
    expiryTime: loginData.expiry_time || null,
  };
};

module.exports = {
  IST_TZ,
  isIsoDate,
  getIstNowParts,
  addDaysIso,
  getWeekdayLabel,
  isWeekendIso,
  getUpcomingWeekdays,
  getHolidayByDate,
  addHoliday,
  removeHoliday,
  listUpcomingHolidays,
  getDayStatus,
  isWithinTradingWindow,
  checkTodayAngelToken,
};
