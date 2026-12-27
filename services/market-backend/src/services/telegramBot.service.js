/* eslint-disable no-console */
const axios = require("axios");
const { LoginService } = require("./smartapi.service");
const MARKET_CONFIG = require("../config/market.config");
const {
  getIstNowParts,
  addDaysIso,
  getUpcomingWeekdays,
  addHoliday,
  removeHoliday,
  listUpcomingHolidays,
  getDayStatus,
  checkTodayAngelToken,
  isIsoDate,
} = require("./marketCalendar.service");
const {
  DEFAULT_RETENTION_DAYS,
  getIntradaySnapshotStats,
} = require("./intradaySnapshot.service");

const loginService = new LoginService();

const getBotToken = () => String(process.env.TELEGRAM_BOT_TOKEN || "").trim();

const getAllowedChatIds = () =>
  new Set(
    String(process.env.TELEGRAM_ALLOWED_CHAT_ID || "")
      .split(",")
      .map((s) => s.trim())
      .filter(Boolean),
  );

const isTelegramConfigured = () => Boolean(getBotToken() && getAllowedChatIds().size > 0);

const apiUrl = (method) => `https://api.telegram.org/bot${getBotToken()}/${method}`;

let pollingActive = false;
let pollOffset = 0;
let pollTimer = null;
const awaitingTotpChats = new Set();

const sendMessage = async (chatId, text, replyMarkup = null) => {
  if (!getBotToken() || !chatId) return null;
  const payload = {
    chat_id: chatId,
    text,
    parse_mode: "HTML",
    disable_web_page_preview: true,
  };
  if (replyMarkup) payload.reply_markup = replyMarkup;

  try {
    const res = await axios.post(apiUrl("sendMessage"), payload, { timeout: 15_000 });
    return res?.data?.result || null;
  } catch (err) {
    console.error("[telegram] sendMessage failed:", err?.response?.data?.description || err?.message || err);
    return null;
  }
};

const answerCallbackQuery = async (callbackQueryId, text = "") => {
  if (!getBotToken() || !callbackQueryId) return;
  try {
    await axios.post(
      apiUrl("answerCallbackQuery"),
      { callback_query_id: callbackQueryId, text: String(text || "").slice(0, 180) },
      { timeout: 10_000 },
    );
  } catch (_) {}
};

const sendTelegramAlert = async (text, replyMarkup = null) => {
  if (!isTelegramConfigured()) return 0;
  let sent = 0;
  for (const chatId of getAllowedChatIds()) {
    const ok = await sendMessage(chatId, text, replyMarkup);
    if (ok) sent += 1;
  }
  return sent;
};

const buildMainMenuKeyboard = () => ({
  inline_keyboard: [
    [
      { text: "🔑 Login TOTP", callback_data: "menu:login" },
      { text: "📊 Status", callback_data: "menu:status" },
    ],
    [
      { text: "📅 Mark Holiday", callback_data: "menu:holiday" },
      { text: "📋 Holidays", callback_data: "menu:holidays" },
    ],
    [
      { text: "📸 Snapshot Now", callback_data: "menu:snapshot" },
      { text: "⚡ Run EOD Now", callback_data: "menu:eod" },
    ],
  ],
});

const buildHolidayMenuKeyboard = () => {
  const ist = getIstNowParts();
  const upcoming = getUpcomingWeekdays(6, ist.dateIso);
  const rows = [];

  for (let i = 0; i < upcoming.length; i += 2) {
    const pair = upcoming.slice(i, i + 2).map((d) => ({
      text: d.dateIso === ist.dateIso ? `Today (${d.label})` : d.label,
      callback_data: `hol:add:${d.dateIso}`,
    }));
    rows.push(pair);
  }

  rows.push([
    { text: "📋 View Holidays", callback_data: "menu:holidays" },
    { text: "⬅️ Menu", callback_data: "menu:home" },
  ]);

  return { inline_keyboard: rows };
};

const buildHolidaysListKeyboard = (holidays = []) => {
  const rows = holidays.slice(0, 8).map((h) => [
    { text: `❌ Remove ${h.holiday_date} (${h.reason.slice(0, 20)})`, callback_data: `hol:del:${h.holiday_date}` },
  ]);
  rows.push([
    { text: "➕ Add Holiday", callback_data: "menu:holiday" },
    { text: "⬅️ Menu", callback_data: "menu:home" },
  ]);
  return { inline_keyboard: rows };
};

const buildMorningReminderKeyboard = (dateIso) => ({
  inline_keyboard: [
    [
      { text: "🔑 Enter TOTP", callback_data: "menu:login" },
      { text: `📅 Mark ${dateIso} Holiday`, callback_data: `hol:add:${dateIso}` },
    ],
  ],
});

const formatStatusMessage = async () => {
  const [day, token, stats, holidays] = await Promise.all([
    getDayStatus(),
    checkTodayAngelToken(),
    getIntradaySnapshotStats(),
    listUpcomingHolidays(5),
  ]);

  const dayLabel = day.isTradingDay
    ? "🟢 Trading Day"
    : day.isHoliday
    ? `🏖️ Holiday (${day.holidayReason})`
    : "⚪ Weekend";

  const tokenLabel = token.isOnline
    ? "🟢 Online"
    : `🟡 Waiting (${token.reason})`;

  const nextHol = holidays.length
    ? holidays.map((h) => `• ${h.holiday_date} — ${h.reason}`).join("\n")
    : "None scheduled";

  return [
    `<b>📊 Run4Dream Market Status</b>`,
    `<b>Date:</b> ${day.dateIso} (${day.label})`,
    `<b>Session:</b> ${dayLabel}`,
    `<b>Angel One Token:</b> ${tokenLabel}`,
    `<b>Intraday 15m (rolling ${DEFAULT_RETENTION_DAYS}d):</b> ${stats.total_rows.toLocaleString("en-IN")} rows / ${stats.total_days} days`,
    `<b>Latest Snapshot:</b> ${stats.latest_snapshot_ts || "None yet"}`,
    `<b>Latest Day Coverage:</b> ${stats.latest_day_stock_rows} stocks · ${stats.latest_day_index_rows} indices`,
    ``,
    `<b>Upcoming Holidays:</b>\n${nextHol}`,
  ].join("\n");
};

const handleTotpLogin = async (chatId, totp, hooks) => {
  const cleanTotp = String(totp || "").trim();
  if (!/^\d{6}$/.test(cleanTotp)) {
    await sendMessage(chatId, "⚠️ Please send a valid <b>6-digit</b> TOTP code.");
    return;
  }

  await sendMessage(chatId, "⏳ Verifying TOTP with Angel One...");
  try {
    await loginService.generateTokenWithTOTP({
      totp: cleanTotp,
      market: {
        open_time: MARKET_CONFIG.MARKET_OPEN_TIME,
        close_time: MARKET_CONFIG.MARKET_CLOSE_TIME,
      },
      scheduler: {
        state: "NOT_STARTED",
        current_phase: "NONE",
      },
    });
    awaitingTotpChats.delete(String(chatId));
    await sendMessage(
      chatId,
      "✅ <b>Angel One login successful!</b>\nIntraday 15-min snapshots (stocks + indices) and 4:15 PM EOD are now armed.",
      buildMainMenuKeyboard(),
    );
    if (typeof hooks?.onTokenRefreshed === "function") {
      hooks.onTokenRefreshed().catch((err) => {
        console.error("[telegram] onTokenRefreshed hook error:", err?.message || err);
      });
    }
  } catch (err) {
    // Never log the raw TOTP value
    console.error("[telegram] SmartAPI TOTP login failed:", err?.message || err);
    await sendMessage(
      chatId,
      `❌ <b>Login failed:</b> ${String(err?.message || "Invalid TOTP").slice(0, 200)}\nSend a fresh 6-digit TOTP to try again.`,
    );
  }
};

const handleTextMessage = async (msg, hooks) => {
  const chatId = String(msg?.chat?.id || "");
  if (!getAllowedChatIds().has(chatId)) return; // Strict whitelist

  const rawText = String(msg?.text || "").trim();
  if (!rawText) return;
  const senderLabel = msg?.from?.username || msg?.from?.first_name || chatId;

  // Accept direct 6-digit TOTP reply anytime (whether or not /login was tapped first)
  if (/^\d{6}$/.test(rawText)) {
    await handleTotpLogin(chatId, rawText, hooks);
    return;
  }

  const [cmdRaw, ...rest] = rawText.split(/\s+/);
  const cmd = cmdRaw.toLowerCase().split("@")[0];

  if (cmd === "/start" || cmd === "/menu") {
    await sendMessage(chatId, "<b>Run4Dream Control Menu</b>\nChoose an action:", buildMainMenuKeyboard());
    return;
  }

  if (cmd === "/login") {
    awaitingTotpChats.add(chatId);
    await sendMessage(chatId, "🔑 Reply with your current <b>6-digit Angel One TOTP</b> (e.g. <code>482913</code>).");
    return;
  }

  if (cmd === "/status") {
    await sendMessage(chatId, await formatStatusMessage(), buildMainMenuKeyboard());
    return;
  }

  if (cmd === "/holiday") {
    const argDate = rest[0] || "";
    if (argDate && isIsoDate(argDate)) {
      const reason = rest.slice(1).join(" ").trim() || "Market Holiday";
      const saved = await addHoliday({ dateIso: argDate, reason, source: "telegram", createdBy: senderLabel });
      await sendMessage(
        chatId,
        `🏖️ Marked <b>${saved.holiday_date}</b> as holiday (<i>${saved.reason}</i>).`,
        buildMainMenuKeyboard(),
      );
      return;
    }

    if (argDate.toLowerCase() === "today") {
      const todayIso = getIstNowParts().dateIso;
      const reason = rest.slice(1).join(" ").trim() || "Market Holiday";
      const saved = await addHoliday({ dateIso: todayIso, reason, source: "telegram", createdBy: senderLabel });
      await sendMessage(chatId, `🏖️ Marked today (<b>${saved.holiday_date}</b>) as holiday.`, buildMainMenuKeyboard());
      return;
    }

    if (argDate.toLowerCase() === "tomorrow") {
      const tomIso = addDaysIso(getIstNowParts().dateIso, 1);
      const reason = rest.slice(1).join(" ").trim() || "Market Holiday";
      const saved = await addHoliday({ dateIso: tomIso, reason, source: "telegram", createdBy: senderLabel });
      await sendMessage(chatId, `🏖️ Marked tomorrow (<b>${saved.holiday_date}</b>) as holiday.`, buildMainMenuKeyboard());
      return;
    }

    await sendMessage(
      chatId,
      "📅 <b>Mark a Market Holiday</b>\nTap a date below, or send:\n<code>/holiday YYYY-MM-DD Reason</code>",
      buildHolidayMenuKeyboard(),
    );
    return;
  }

  if (cmd === "/unholiday") {
    const argDate = rest[0] || "";
    if (!isIsoDate(argDate)) {
      await sendMessage(chatId, "Usage: <code>/unholiday YYYY-MM-DD</code>");
      return;
    }
    const removed = await removeHoliday(argDate);
    await sendMessage(
      chatId,
      removed ? `✅ Removed holiday <b>${argDate}</b>.` : `ℹ️ No holiday found for <b>${argDate}</b>.`,
      buildMainMenuKeyboard(),
    );
    return;
  }

  if (cmd === "/holidays") {
    const list = await listUpcomingHolidays(15);
    const body = list.length
      ? list.map((h) => `• <b>${h.holiday_date}</b> — ${h.reason}`).join("\n")
      : "No upcoming holidays marked.";
    await sendMessage(chatId, `<b>📋 Upcoming Holidays</b>\n${body}`, buildHolidaysListKeyboard(list));
    return;
  }

  if (cmd === "/snapshot") {
    if (typeof hooks?.onRunSnapshot === "function") {
      await sendMessage(chatId, "📸 Starting 15-min FULL snapshot (indices + stocks)...");
      hooks.onRunSnapshot({ manual: true }).catch(() => {});
    } else {
      await sendMessage(chatId, "Snapshot handler not connected.");
    }
    return;
  }

  if (cmd === "/eod") {
    if (typeof hooks?.onRunEod === "function") {
      await sendMessage(chatId, "⚡ Starting daily EOD pipeline...");
      hooks.onRunEod({ manual: true }).catch(() => {});
    } else {
      await sendMessage(chatId, "EOD handler not connected.");
    }
    return;
  }

  await sendMessage(chatId, "Unknown command. Tap a button below:", buildMainMenuKeyboard());
};

const handleCallbackQuery = async (cb, hooks) => {
  const chatId = String(cb?.message?.chat?.id || "");
  if (!getAllowedChatIds().has(chatId)) {
    await answerCallbackQuery(cb?.id, "Unauthorized");
    return;
  }

  const data = String(cb?.data || "");
  const senderLabel = cb?.from?.username || cb?.from?.first_name || chatId;

  if (data === "menu:home") {
    await answerCallbackQuery(cb.id);
    await sendMessage(chatId, "<b>Run4Dream Control Menu</b>", buildMainMenuKeyboard());
    return;
  }

  if (data === "menu:login") {
    await answerCallbackQuery(cb.id, "Send 6-digit TOTP");
    awaitingTotpChats.add(chatId);
    await sendMessage(chatId, "🔑 Reply with your current <b>6-digit Angel One TOTP</b> (e.g. <code>482913</code>).");
    return;
  }

  if (data === "menu:status") {
    await answerCallbackQuery(cb.id);
    await sendMessage(chatId, await formatStatusMessage(), buildMainMenuKeyboard());
    return;
  }

  if (data === "menu:holiday") {
    await answerCallbackQuery(cb.id);
    await sendMessage(
      chatId,
      "📅 <b>Select a date to mark as holiday</b>\n(Or send <code>/holiday YYYY-MM-DD Reason</code>)",
      buildHolidayMenuKeyboard(),
    );
    return;
  }

  if (data === "menu:holidays") {
    await answerCallbackQuery(cb.id);
    const list = await listUpcomingHolidays(15);
    const body = list.length
      ? list.map((h) => `• <b>${h.holiday_date}</b> — ${h.reason}`).join("\n")
      : "No upcoming holidays marked.";
    await sendMessage(chatId, `<b>📋 Upcoming Holidays</b>\n${body}`, buildHolidaysListKeyboard(list));
    return;
  }

  if (data === "menu:snapshot") {
    await answerCallbackQuery(cb.id, "Snapshot started");
    await sendMessage(chatId, "📸 Starting 15-min FULL snapshot (indices + stocks)...");
    if (typeof hooks?.onRunSnapshot === "function") {
      hooks.onRunSnapshot({ manual: true }).catch(() => {});
    }
    return;
  }

  if (data === "menu:eod") {
    await answerCallbackQuery(cb.id, "EOD started");
    await sendMessage(chatId, "⚡ Starting daily EOD pipeline...");
    if (typeof hooks?.onRunEod === "function") {
      hooks.onRunEod({ manual: true }).catch(() => {});
    }
    return;
  }

  if (data.startsWith("hol:add:")) {
    const dateIso = data.slice(8);
    if (!isIsoDate(dateIso)) {
      await answerCallbackQuery(cb.id, "Invalid date");
      return;
    }
    await addHoliday({ dateIso, reason: "Manual Holiday", source: "telegram", createdBy: senderLabel });
    await answerCallbackQuery(cb.id, `Marked ${dateIso}`);
    await sendMessage(
      chatId,
      `🏖️ Marked <b>${dateIso}</b> as a market holiday. Scheduled snapshots & EOD will skip this day.`,
      buildMainMenuKeyboard(),
    );
    return;
  }

  if (data.startsWith("hol:del:")) {
    const dateIso = data.slice(8);
    if (!isIsoDate(dateIso)) {
      await answerCallbackQuery(cb.id, "Invalid date");
      return;
    }
    const removed = await removeHoliday(dateIso);
    await answerCallbackQuery(cb.id, removed ? "Removed" : "Not found");
    const list = await listUpcomingHolidays(15);
    const body = list.length
      ? list.map((h) => `• <b>${h.holiday_date}</b> — ${h.reason}`).join("\n")
      : "No upcoming holidays marked.";
    await sendMessage(
      chatId,
      `${removed ? `✅ Removed <b>${dateIso}</b>.` : `ℹ️ Not found: ${dateIso}`}\n\n<b>📋 Upcoming Holidays</b>\n${body}`,
      buildHolidaysListKeyboard(list),
    );
    return;
  }

  await answerCallbackQuery(cb.id);
};

const pollOnce = async (hooks) => {
  if (!pollingActive || !isTelegramConfigured()) return;

  try {
    const res = await axios.get(apiUrl("getUpdates"), {
      params: { offset: pollOffset, timeout: 25, allowed_updates: JSON.stringify(["message", "callback_query"]) },
      timeout: 35_000,
    });
    const updates = Array.isArray(res?.data?.result) ? res.data.result : [];
    for (const upd of updates) {
      pollOffset = Math.max(pollOffset, Number(upd.update_id) + 1);
      if (upd.message) {
        await handleTextMessage(upd.message, hooks);
      } else if (upd.callback_query) {
        await handleCallbackQuery(upd.callback_query, hooks);
      }
    }
  } catch (err) {
    console.warn("[telegram] Poll warning:", err?.response?.data?.description || err?.message || err);
    await new Promise((r) => setTimeout(r, 3000));
  }

  if (pollingActive) {
    pollTimer = setTimeout(() => pollOnce(hooks), 300);
  }
};

const registerBotCommands = async () => {
  try {
    await axios.post(
      apiUrl("setMyCommands"),
      {
        commands: [
          { command: "menu", description: "Open control menu" },
          { command: "login", description: "Enter today's 6-digit Angel One TOTP" },
          { command: "holiday", description: "Mark a market holiday (menu or date)" },
          { command: "holidays", description: "View or remove upcoming holidays" },
          { command: "status", description: "Check token, trading day & snapshot status" },
          { command: "snapshot", description: "Capture 15-min FULL snapshot now" },
          { command: "eod", description: "Run daily EOD pipeline now" },
        ],
      },
      { timeout: 10_000 },
    );
  } catch (_) {}
};

const startTelegramBot = (hooks = {}) => {
  if (!isTelegramConfigured()) {
    console.log("[telegram] Bot disabled (set TELEGRAM_BOT_TOKEN and TELEGRAM_ALLOWED_CHAT_ID in env to enable).");
    return false;
  }
  if (pollingActive) return true;
  pollingActive = true;
  registerBotCommands();
  console.log("[telegram] Bot long-polling active (whitelisted chat IDs configured).");
  pollOnce(hooks);
  return true;
};

const stopTelegramBot = () => {
  pollingActive = false;
  if (pollTimer) {
    clearTimeout(pollTimer);
    pollTimer = null;
  }
};

module.exports = {
  isTelegramConfigured,
  sendTelegramAlert,
  buildMorningReminderKeyboard,
  buildMainMenuKeyboard,
  startTelegramBot,
  stopTelegramBot,
};
