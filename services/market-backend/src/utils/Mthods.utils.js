const { MARKET_CLOSE_TIME } = require("../config/market.config");
const redis = require("../config/redis.config");
const { REDIS_KEYS } = require("./Constants/redisKey.consants");

exports.isSameDay = (t1, t2) => {
  const d1 = new Date(t1);
  const d2 = new Date(t2);

  return (
    d1.getFullYear() === d2.getFullYear() &&
    d1.getMonth() === d2.getMonth() &&
    d1.getDate() === d2.getDate()
  );
};

exports.isMarketClosed = async () => {
  const now = new Date();
  const market = await redis.get(REDIS_KEYS.MARKET_TIME);
  console.log("Market open time:", market, "now:", now);
  const [hh, mm] = JSON.parse(market)
    .close_time.toString()
    .split(":")
    .map(Number);

  const marketClose = new Date();
  marketClose.setHours(hh, mm, 0, 0);
  console.log("Market close time:", marketClose, now >= marketClose);

  return now >= marketClose;
};

exports.toSmartApiDate = (date, time = "09:15") => {
  return `${date} ${time}`;
};

const toIstDateKey = (value) => {
  if (!value) return null;
  if (typeof value === "string") {
    const trimmed = value.trim();
    if (/^\d{4}-\d{2}-\d{2}/.test(trimmed)) {
      return trimmed.slice(0, 10);
    }
  }
  const date = value instanceof Date ? value : new Date(value);
  if (Number.isNaN(date.getTime())) return null;
  const parts = new Intl.DateTimeFormat("en-CA", {
    timeZone: "Asia/Kolkata",
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
  }).formatToParts(date);
  const year = parts.find((part) => part.type === "year")?.value;
  const month = parts.find((part) => part.type === "month")?.value;
  const day = parts.find((part) => part.type === "day")?.value;
  return year && month && day ? `${year}-${month}-${day}` : null;
};

exports.toIstDateKey = toIstDateKey;

exports.normalizeEodDate = (timestamp) => {
  const dateKey = toIstDateKey(timestamp);
  if (!dateKey) return new Date(NaN);
  return new Date(`${dateKey}T00:00:00.000Z`);
};
