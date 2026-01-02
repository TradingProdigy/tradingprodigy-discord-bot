require("dotenv").config();
const { Client, GatewayIntentBits } = require("discord.js");
const Database = require("better-sqlite3");
const cron = require("node-cron");
const { DateTime } = require("luxon");

// ====== CONFIG ======
const PREFIX = "!";
const TZ = "Europe/London";
const DB_PATH = process.env.DB_PATH || "./trades.db"; // can override for hosting persistence

// Daily window (London time)
const WINDOW_START_HOUR = 9;   // 09:00
const WINDOW_END_HOUR = 21;    // 21:00

// ====== DATABASE ======
const db = new Database(DB_PATH);

// Trades table (+ columns)
db.exec(`
  CREATE TABLE IF NOT EXISTS trades (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id TEXT NOT NULL,
    username TEXT NOT NULL,
    ticker TEXT NOT NULL,
    qty INTEGER NOT NULL,              -- BUY qty (0 = unspecified) OR SELL qty (0 = unspecified)
    price REAL NOT NULL,               -- BUY entry or SELL exit
    side TEXT NOT NULL,                -- 'BUY' or 'SELL'
    created_at TEXT NOT NULL,          -- stored as UTC "yyyy-MM-dd HH:mm:ss"

    remaining_qty INTEGER DEFAULT 0,   -- only meaningful when qty known
    realized_profit REAL DEFAULT 0,    -- cash P/L sum for qty-known sells
    log_channel_id TEXT,
    log_message_id TEXT,
    parent_buy_id INTEGER
  );
`);

db.exec(`
  CREATE TABLE IF NOT EXISTS daily_summaries (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    day TEXT NOT NULL UNIQUE,          -- London date e.g. 2026-01-02
    ran_at_utc TEXT NOT NULL
  );
`);

// --- Migration helper (safe) ---
function ensureColumn(table, colName, colDefSql) {
  const cols = db.prepare(`PRAGMA table_info(${table})`).all().map(r => r.name);
  if (!cols.includes(colName)) db.exec(`ALTER TABLE ${table} ADD COLUMN ${colDefSql};`);
}
ensureColumn("trades", "remaining_qty", "remaining_qty INTEGER DEFAULT 0");
ensureColumn("trades", "realized_profit", "realized_profit REAL DEFAULT 0");
ensureColumn("trades", "log_channel_id", "log_channel_id TEXT");
ensureColumn("trades", "log_message_id", "log_message_id TEXT");
ensureColumn("trades", "parent_buy_id", "parent_buy_id INTEGER");

// Prepared statements
const insertBuy = db.prepare(`
  INSERT INTO trades (user_id, username, ticker, qty, price, side, created_at, remaining_qty, realized_profit, log_channel_id, log_message_id)
  VALUES (?, ?, ?, ?, ?, 'BUY', ?, ?, 0, ?, ?)
`);

const insertSell = db.prepare(`
  INSERT INTO trades (user_id, username, ticker, qty, price, side, created_at, parent_buy_id)
  VALUES (?, ?, ?, ?, ?, 'SELL', ?, ?)
`);

const getLatestBuy = db.prepare(`
  SELECT *
  FROM trades
  WHERE user_id = ?
    AND ticker = ?
    AND side = 'BUY'
  ORDER BY id DESC
  LIMIT 1
`);

const updateBuyAfterSell = db.prepare(`
  UPDATE trades
  SET remaining_qty = ?, realized_profit = ?
  WHERE id = ?
`);

const markSummaryRan = db.prepare(`
  INSERT INTO daily_summaries (day, ran_at_utc) VALUES (?, ?)
`);

const hasSummaryRan = db.prepare(`
  SELECT day FROM daily_summaries WHERE day = ?
`);

// For daily summary: all SELL rows in UTC window
const getSellsInUtcWindow = db.prepare(`
  SELECT s.*, b.price AS buy_price, b.qty AS buy_qty
  FROM trades s
  LEFT JOIN trades b ON b.id = s.parent_buy_id
  WHERE s.side = 'SELL'
    AND s.created_at >= ?
    AND s.created_at < ?
  ORDER BY s.created_at ASC
`);

// ====== TIME HELPERS ======
function nowUtcSql() {
  // UTC "yyyy-MM-dd HH:mm:ss"
  return DateTime.utc().toFormat("yyyy-LL-dd HH:mm:ss");
}
function utcSqlFromLuxon(dt) {
  return dt.toUTC().toFormat("yyyy-LL-dd HH:mm:ss");
}
function londonNow() {
  return DateTime.now().setZone(TZ);
}

// ====== PARSERS ======
function validTicker(t) {
  return /^[A-Z0-9.\-]{1,10}$/.test(t);
}

function parseBought(content) {
  // !bought TSLA Q10 243.50
  // !bought TSLA 243.50
  const parts = content.trim().split(/\s+/);
  const cmd = (parts[0] || "").toLowerCase();
  if (cmd !== "!bought") return { ok: false, error: "Unknown command." };

  if (parts.length !== 3 && parts.length !== 4) {
    return { ok: false, error: "Formats:\n!bought TSLA Q10 243.50\n!bought TSLA 243.50" };
  }

  const ticker = (parts[1] || "").toUpperCase();
  if (!validTicker(ticker)) return { ok: false, error: "Invalid ticker." };

  let qty = 0;
  let priceStr = "";

  if (parts.length === 4) {
    const qtyRaw = (parts[2] || "").toUpperCase();
    if (!qtyRaw.startsWith("Q")) return { ok: false, error: "Quantity must look like Q10" };
    qty = parseInt(qtyRaw.slice(1), 10);
    if (!Number.isInteger(qty) || qty <= 0) return { ok: false, error: "Quantity must be a positive number." };
    priceStr = parts[3];
  } else {
    priceStr = parts[2];
  }

  const price = Number(priceStr);
  if (!Number.isFinite(price) || price <= 0) return { ok: false, error: "Price must be a positive number." };

  return { ok: true, ticker, qty, price };
}

function parseSold(content) {
  // !sold TSLA 250.00
  // !sold TSLA Q5 250.00
  const parts = content.trim().split(/\s+/);
  const cmd = (parts[0] || "").toLowerCase();
  if (cmd !== "!sold") return { ok: false, error: "Unknown command." };

  if (parts.length !== 3 && parts.length !== 4) {
    return { ok: false, error: "Formats:\n!sold TSLA 250.00\n!sold TSLA Q5 250.00" };
  }

  const ticker = (parts[1] || "").toUpperCase();
  if (!validTicker(ticker)) return { ok: false, error: "Invalid ticker." };

  let qty = 0;
  let priceStr = "";

  if (parts.length === 4) {
    const qtyRaw = (parts[2] || "").toUpperCase();
    if (!qtyRaw.startsWith("Q")) return { ok: false, error: "Quantity must look like Q5" };
    qty = parseInt(qtyRaw.slice(1), 10);
    if (!Number.isInteger(qty) || qty <= 0) return { ok: false, error: "Quantity must be a positive number." };
    priceStr = parts[3];
  } else {
    priceStr = parts[2];
  }

  const price = Number(priceStr);
  if (!Number.isFinite(price) || price <= 0) return { ok: false, error: "Price must be a positive number." };

  return { ok: true, ticker, qty, price };
}

// ====== FORMATTERS ======
function fmtMoney(n) {
  return (Math.round(n * 100) / 100).toFixed(2);
}
function fmtPct(n) {
  return (Math.round(n * 100) / 100).toFixed(2);
}

// ====== DISCORD CLIENT ======
const client = new Client({
  intents: [
    GatewayIntentBits.Guilds,
    GatewayIntentBits.GuildMessages,
    GatewayIntentBits.MessageContent,
  ],
});

client.on("ready", () => {
  console.log(`✅ Logged in as ${client.user.tag}`);

  // Daily summary at 21:00 London time, every day
  cron.schedule(
    "0 21 * * *",
    async () => {
      await runDailySummary().catch((e) => console.error("Daily summary error:", e));
    },
    { timezone: TZ }
  );
});

// ====== CORE: DAILY SUMMARY ======
async function runDailySummary() {
  const summaryChannelId = process.env.DAILY_SUMMARY_CHANNEL_ID;
  if (!summaryChannelId) {
    console.log("⚠️ DAILY_SUMMARY_CHANNEL_ID not set; skipping summary.");
    return;
  }

  const summaryChannel = await client.channels.fetch(summaryChannelId).catch(() => null);
  if (!summaryChannel || !summaryChannel.isTextBased()) {
    console.log("⚠️ Summary channel not found / not text-based; skipping summary.");
    return;
  }

  const nowLon = londonNow();
  const dayKey = nowLon.toFormat("yyyy-LL-dd");

  // Ensure we only run once per day (prevents duplicates on restarts)
  if (hasSummaryRan.get(dayKey)) {
    console.log(`ℹ️ Summary already ran for ${dayKey}; skipping.`);
    return;
  }

  // Build London window for THAT day (09:00–21:00 London)
  const startLon = nowLon.set({ hour: WINDOW_START_HOUR, minute: 0, second: 0, millisecond: 0 });
  const endLon = nowLon.set({ hour: WINDOW_END_HOUR, minute: 0, second: 0, millisecond: 0 });

  // Convert to UTC strings for DB filter
  const utcStart = utcSqlFromLuxon(startLon);
  const utcEnd = utcSqlFromLuxon(endLon);

  const sells = getSellsInUtcWindow.all(utcStart, utcEnd);

  // Only users who actually sold something today
  if (!sells.length) {
    console.log(`ℹ️ No sells in window for ${dayKey}; no summaries posted.`);
    markSummaryRan.run(dayKey, nowUtcSql());
    return;
  }

  // Group by user
  const byUser = new Map();
  for (const s of sells) {
    if (!byUser.has(s.user_id)) byUser.set(s.user_id, []);
    byUser.get(s.user_id).push(s);
  }

  // Post one message per user
  for (const [userId, rows] of byUser.entries()) {
    const mention = `<@${userId}>`;

    let closedTrades = 0;
    let wins = 0;
    let pctSum = 0;
    let bestPct = -Infinity;

    let cashSum = 0;
    let cashCount = 0; // number of sells with valid cash calc

    for (const r of rows) {
      // Need buy price to compute % (should exist if parent_buy_id was recorded)
      const buyPrice = Number(r.buy_price);
      const sellPrice = Number(r.price);
      if (!Number.isFinite(buyPrice) || buyPrice <= 0) continue;

      const pct = ((sellPrice - buyPrice) / buyPrice) * 100;
      closedTrades += 1;
      pctSum += pct;
      if (pct > 0) wins += 1;
      if (pct > bestPct) bestPct = pct;

      // Cash only if buy_qty known AND sell qty known (>0)
      const buyQtyKnown = Number(r.buy_qty) > 0;
      const sellQtyKnown = Number(r.qty) > 0;

      if (buyQtyKnown && sellQtyKnown) {
        const cash = (sellPrice - buyPrice) * Number(r.qty);
        cashSum += cash;
        cashCount += 1;
      }
    }

    if (closedTrades === 0) continue; // safety

    const winRate = (wins / closedTrades) * 100;
    const avgPct = pctSum / closedTrades;

    const cashLine =
      cashCount > 0
        ? `• Cash P/L: **${fmtMoney(cashSum)}**`
        : `• Cash P/L: **N/A (qty not provided)**`;

    const msg =
      `📊 **Daily Trade Summary (${dayKey})**\n` +
      `${mention}\n\n` +
      `• Trades closed: **${closedTrades}**\n` +
      `• Win rate: **${fmtPct(winRate)}%**\n` +
      `• Avg return: **${fmtPct(avgPct)}%**\n` +
      `• Best trade: **${fmtPct(bestPct)}%**\n` +
      `${cashLine}\n\n` +
      `Trading window: **09:00–21:00 (${TZ})**`;

    await summaryChannel.send({
      content: msg,
      allowedMentions: { users: [userId] },
    });
  }

  // Mark day as completed
  markSummaryRan.run(dayKey, nowUtcSql());
  console.log(`✅ Posted daily summaries for ${dayKey}.`);
}

// ====== COMMAND HANDLERS ======
client.on("messageCreate", async (message) => {
  try {
    if (message.author.bot) return;
    if (!message.content.startsWith(PREFIX)) return;

    const lower = message.content.toLowerCase();

    // ----- BOUGHT -----
    if (lower.startsWith("!bought")) {
      const parsed = parseBought(message.content);
      if (!parsed.ok) return void message.reply(`❌ ${parsed.error}`);

      const tradesChannelId = process.env.TRADES_CHANNEL_ID;
      if (!tradesChannelId) return void message.reply("⚠️ TRADES_CHANNEL_ID is not set in .env");

      const tradesChannel = await client.channels.fetch(tradesChannelId).catch(() => null);
      if (!tradesChannel || !tradesChannel.isTextBased()) {
        return void message.reply("⚠️ Trades channel not found or not a text channel.");
      }

      const createdAtUtc = nowUtcSql();
      const mention = `<@${message.author.id}>`;
      const qtyText = parsed.qty > 0 ? `${parsed.qty}` : "N/A";

      const buyMsg = await tradesChannel.send({
        content:
          `${mention}\n` +
          `🟩 **Buy (pending ID...)**\n` +
          `• User: **${message.author.username}**\n` +
          `• Ticker: **${parsed.ticker}**\n` +
          `• Qty: **${qtyText}**\n` +
          `• Entry: **${parsed.price}**\n` +
          `• Time (UTC): **${createdAtUtc}**`,
        allowedMentions: { users: [message.author.id] },
      });

      const remainingQty = parsed.qty > 0 ? parsed.qty : 0;

      const info = insertBuy.run(
        message.author.id,
        message.author.username,
        parsed.ticker,
        parsed.qty,
        parsed.price,
        createdAtUtc,
        remainingQty,
        String(tradesChannelId),
        String(buyMsg.id)
      );

      const buyId = info.lastInsertRowid;

      await buyMsg.edit({
        content:
          `${mention}\n` +
          `🟩 **Buy (Trade #${buyId})**\n` +
          `• User: **${message.author.username}**\n` +
          `• Ticker: **${parsed.ticker}**\n` +
          `• Qty: **${qtyText}**\n` +
          `• Entry: **${parsed.price}**\n` +
          `• Time (UTC): **${createdAtUtc}**`,
        allowedMentions: { users: [message.author.id] },
      });

      await message.react("✅").catch(() => {});
      if ((process.env.DELETE_COMMAND_MESSAGES || "").toLowerCase() === "true") {
        await message.delete().catch(() => {});
      }
      return;
    }

    // ----- SOLD -----
    if (lower.startsWith("!sold")) {
      const parsed = parseSold(message.content);
      if (!parsed.ok) return void message.reply(`❌ ${parsed.error}`);

      const buy = getLatestBuy.get(message.author.id, parsed.ticker);
      if (!buy) {
        return void message.reply(`❌ No BUY found for **${parsed.ticker}**. Log one first with \`!bought ${parsed.ticker} 123.45\``);
      }

      const mention = `<@${message.author.id}>`;
      const tradesChannelId = buy.log_channel_id || process.env.TRADES_CHANNEL_ID;
      const tradesChannel = await client.channels.fetch(tradesChannelId).catch(() => null);

      const createdAtUtc = nowUtcSql();
      const pctProfit = ((parsed.price - buy.price) / buy.price) * 100;

      // If buy qty unknown -> allow sell, % only
      if (!buy.qty || buy.qty === 0) {
        const sellQtyUnknown = parsed.qty > 0 ? parsed.qty : 0;

        insertSell.run(
          message.author.id,
          message.author.username,
          parsed.ticker,
          sellQtyUnknown,
          parsed.price,
          createdAtUtc,
          buy.id
        );

        if (tradesChannel && tradesChannel.isTextBased() && buy.log_message_id) {
          const originalMsg = await tradesChannel.messages.fetch(buy.log_message_id).catch(() => null);
          if (originalMsg) {
            const soldQtyLine = sellQtyUnknown > 0 ? `• Sold Qty: **${sellQtyUnknown}**\n` : "";
            await originalMsg.edit({
              content:
                `${mention}\n` +
                `🟩 **Buy (Trade #${buy.id})**\n` +
                `• User: **${buy.username}**\n` +
                `• Ticker: **${buy.ticker}**\n` +
                `• Qty: **N/A**\n` +
                `• Entry: **${buy.price}**\n` +
                `• Time (UTC): **${buy.created_at}**\n\n` +
                `🟥 **Sell**\n` +
                `• Sell: **${parsed.price}**\n` +
                soldQtyLine +
                `• Return: **${fmtPct(pctProfit)}%**\n` +
                `• Cash P/L: **N/A (qty not provided)**`,
              allowedMentions: { users: [message.author.id] },
            });
          }
        }

        if (tradesChannel && tradesChannel.isTextBased()) {
          await tradesChannel.send({
            content: `${mention} ✅ **Sell logged for ${parsed.ticker}** — return **${fmtPct(pctProfit)}%** (cash P/L N/A).`,
            allowedMentions: { users: [message.author.id] },
          });
        }

        await message.react("✅").catch(() => {});
        if ((process.env.DELETE_COMMAND_MESSAGES || "").toLowerCase() === "true") {
          await message.delete().catch(() => {});
        }
        return;
      }

      // buy qty known -> cash P/L & remaining
      const currentRemaining = buy.remaining_qty > 0 ? buy.remaining_qty : buy.qty;
      const sellQty = parsed.qty > 0 ? parsed.qty : currentRemaining;

      if (sellQty > currentRemaining) {
        return void message.reply(`❌ You only have **${currentRemaining}** shares remaining for ${parsed.ticker}.`);
      }

      const profitValue = (parsed.price - buy.price) * sellQty;
      const newRemaining = currentRemaining - sellQty;
      const newRealized = (buy.realized_profit || 0) + profitValue;

      updateBuyAfterSell.run(newRemaining, newRealized, buy.id);

      insertSell.run(
        message.author.id,
        message.author.username,
        parsed.ticker,
        sellQty,
        parsed.price,
        createdAtUtc,
        buy.id
      );

      if (tradesChannel && tradesChannel.isTextBased() && buy.log_message_id) {
        const originalMsg = await tradesChannel.messages.fetch(buy.log_message_id).catch(() => null);
        if (originalMsg) {
          const tail =
            newRemaining > 0
              ? `• Remaining: **${newRemaining}**\n• Realized P/L (so far): **${fmtMoney(newRealized)}**`
              : `• Position: **CLOSED**\n• Total Realized P/L: **${fmtMoney(newRealized)}**`;

          await originalMsg.edit({
            content:
              `${mention}\n` +
              `🟩 **Buy (Trade #${buy.id})**\n` +
              `• User: **${buy.username}**\n` +
              `• Ticker: **${buy.ticker}**\n` +
              `• Qty: **${buy.qty}**\n` +
              `• Entry: **${buy.price}**\n` +
              `• Time (UTC): **${buy.created_at}**\n\n` +
              `🟥 **Sell**\n` +
              `• Sell: **${parsed.price}**\n` +
              `• Sold Qty: **${sellQty}**\n` +
              `• P/L: **${fmtMoney(profitValue)}**  (**${fmtPct(pctProfit)}%**)\n` +
              `${tail}`,
            allowedMentions: { users: [message.author.id] },
          });
        }
      }

      if (tradesChannel && tradesChannel.isTextBased()) {
        await tradesChannel.send({
          content: `${mention} ✅ **Sell logged for ${parsed.ticker}** — updated your original trade message.`,
          allowedMentions: { users: [message.author.id] },
        });
      }

      await message.react("✅").catch(() => {});
      if ((process.env.DELETE_COMMAND_MESSAGES || "").toLowerCase() === "true") {
        await message.delete().catch(() => {});
      }
      return;
    }
  } catch (err) {
    console.error(err);
    try {
      await message.channel.send("⚠️ Something went wrong handling that command.");
    } catch {}
  }
});

client.login(process.env.DISCORD_TOKEN);
