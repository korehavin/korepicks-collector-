// korepicks order-flow collector. Read-only: it listens to Kraken's public stream and
// reports summaries to korepicks. It never places an order and needs no exchange account.
import { createHmac } from "node:crypto";

const URL_ = process.env.KOREPICKS_URL ?? "";
const SECRET = process.env.ORDERFLOW_COLLECTOR_SECRET ?? "";
const DRY = process.env.DRY_RUN === "1";
const EVERY_MS = Math.max(3, Number(process.env.REPORT_SECONDS ?? 5)) * 1000;
const WS_URL = "wss://ws.kraken.com/v2";
const PAIR = "BTC/USD";
const DEPTH = 500;
const WINDOWS = [30, 60, 300];
const KEEP_MS = 330_000;
const SILENT_MS = 15_000;

if (!DRY && (!/^https:\/\//.test(URL_) || SECRET.length < 32)) {
  console.error("Set KOREPICKS_URL (https://...) and ORDERFLOW_COLLECTOR_SECRET (32+ characters).");
  process.exit(1);
}

const health = { bookGaps: 0, tradeGaps: 0, resyncs: 0, connectedSinceTs: Date.now() };
let bids = new Map();
let asks = new Map();
let bookReady = false;
let trades = []; // { id, ts, side, price, qty }
let coverageFrom = null; // exchange time from which the trade list has no hole
let lastTradeId = null;
let exchangeTs = 0;
let lastReported = 0;
let lastMessageAt = 0;
let ws = null;
let backoff = 1000;
let posting = false;

// Kraken's checksum: CRC32 over the best 10 asks then the best 10 bids.
const CRC = (() => {
  const t = new Uint32Array(256);
  for (let n = 0; n < 256; n++) {
    let c = n;
    for (let k = 0; k < 8; k++) c = c & 1 ? 0xedb88320 ^ (c >>> 1) : c >>> 1;
    t[n] = c >>> 0;
  }
  return t;
})();
function crc32(s) {
  let c = 0xffffffff;
  for (let i = 0; i < s.length; i++) c = CRC[(c ^ s.charCodeAt(i)) & 0xff] ^ (c >>> 8);
  return (c ^ 0xffffffff) >>> 0;
}
const digits = (s) => s.replace(".", "").replace(/^0+/, "");
const sortedBids = () => [...bids.values()].sort((a, b) => b.p - a.p);
const sortedAsks = () => [...asks.values()].sort((a, b) => a.p - b.p);
function checksum() {
  const part = (rows) => rows.slice(0, 10).map((r) => digits(r.ps) + digits(r.qs)).join("");
  return crc32(part(sortedAsks()) + part(sortedBids()));
}

// The stream is read as text so prices and sizes keep the exact digits the checksum needs.
function rows(raw, key) {
  const m = raw.match(new RegExp(`"${key}":\\[(.*?)\\]`));
  if (!m) return [];
  return [...m[1].matchAll(/\{"price":([0-9.]+),"qty":([0-9.]+)\}/g)].map((x) => ({ ps: x[1], qs: x[2], p: Number(x[1]), q: Number(x[2]) }));
}
function apply(side, list) {
  for (const r of list) {
    if (r.q === 0) side.delete(r.ps);
    else side.set(r.ps, r);
  }
}
function trim() {
  const b = sortedBids();
  for (const r of b.slice(DEPTH)) bids.delete(r.ps);
  const a = sortedAsks();
  for (const r of a.slice(DEPTH)) asks.delete(r.ps);
}

function subscribe(channel, extra = {}) {
  ws.send(JSON.stringify({ method: "subscribe", params: { channel, symbol: [PAIR], ...extra } }));
}
function resyncBook(why) {
  health.resyncs++;
  bookReady = false;
  console.warn(`book resync: ${why}`);
  ws.send(JSON.stringify({ method: "unsubscribe", params: { channel: "book", symbol: [PAIR], depth: DEPTH } }));
  setTimeout(() => ws?.readyState === 1 && subscribe("book", { depth: DEPTH }), 1000);
}

function onBook(raw, msg) {
  const d = msg.data[0];
  if (msg.type === "snapshot") {
    bids = new Map();
    asks = new Map();
  } else if (!bookReady) return;
  apply(bids, rows(raw, "bids"));
  apply(asks, rows(raw, "asks"));
  trim();
  if (checksum() !== d.checksum) {
    health.bookGaps++;
    return resyncBook("checksum mismatch, an update was missed");
  }
  bookReady = true;
  if (d.timestamp) exchangeTs = Math.max(exchangeTs, Date.parse(d.timestamp));
}

function onTrades(msg) {
  for (const t of msg.data) {
    const id = t.trade_id;
    const ts = Date.parse(t.timestamp);
    if (lastTradeId != null && id <= lastTradeId) continue;
    if (lastTradeId != null && id > lastTradeId + 1) {
      health.tradeGaps += id - lastTradeId - 1;
      coverageFrom = ts; // everything before the hole can no longer be called complete
    }
    if (coverageFrom == null) coverageFrom = ts;
    lastTradeId = id;
    trades.push({ id, ts, side: t.side, price: t.price, qty: t.qty });
    exchangeTs = Math.max(exchangeTs, ts);
  }
  const cut = exchangeTs - KEEP_MS;
  if (trades.length && trades[0].ts < cut) trades = trades.filter((t) => t.ts >= cut);
}

function report() {
  if (!bookReady || coverageFrom == null || exchangeTs === 0) return null;
  const b = sortedBids();
  const a = sortedAsks();
  if (!b.length || !a.length || !(a[0].p > b[0].p)) return null;
  const windows = WINDOWS.map((seconds) => {
    const from = exchangeTs - seconds * 1000;
    const inside = trades.filter((t) => t.ts >= from && t.ts <= exchangeTs);
    let buyVolume = 0;
    let sellVolume = 0;
    for (const t of inside) t.side === "buy" ? (buyVolume += t.qty) : (sellVolume += t.qty);
    return {
      seconds,
      complete: coverageFrom <= from,
      trades: inside.length,
      buyVolume,
      sellVolume,
      firstPrice: inside[0]?.price ?? null,
      lastPrice: inside.at(-1)?.price ?? null,
    };
  });
  return {
    v: 1,
    symbol: "BTC",
    source: "Kraken XBT/USD stream",
    exchangeTs,
    book: { sequence: null, bids: b.map((r) => [r.p, r.q]), asks: a.map((r) => [r.p, r.q]) },
    windows,
    health: { ...health },
  };
}

async function send() {
  if (posting) return;
  if (Date.now() - lastMessageAt > SILENT_MS && ws) {
    console.warn("stream went silent, reconnecting");
    return ws.close();
  }
  const r = report();
  if (!r || r.exchangeTs === lastReported) return; // nothing new from the exchange: send nothing
  if (DRY) {
    lastReported = r.exchangeTs;
    return console.log(JSON.stringify(r));
  }
  posting = true;
  try {
    const body = JSON.stringify(r);
    const stamp = String(Date.now());
    const signature = createHmac("sha256", SECRET).update(`${stamp}.${body}`).digest("hex");
    const res = await fetch(`${URL_.replace(/\/$/, "")}/api/public/orderflow`, {
      method: "POST",
      headers: { "content-type": "application/json", "x-korepicks-timestamp": stamp, "x-korepicks-signature": signature },
      body,
      signal: AbortSignal.timeout(8000),
    });
    lastReported = r.exchangeTs;
    if (!res.ok) console.warn(`korepicks answered ${res.status}: ${(await res.text()).slice(0, 200)}`);
    else if (Date.now() - lastOk > 60_000) {
      lastOk = Date.now();
      console.log(`reporting ok. missed book updates ${health.bookGaps}, missed trades ${health.tradeGaps}, resyncs ${health.resyncs}`);
    }
  } catch (e) {
    console.warn(`report not delivered: ${e.message}`);
  } finally {
    posting = false;
  }
}
let lastOk = 0;

function connect() {
  bookReady = false;
  ws = new WebSocket(WS_URL);
  ws.addEventListener("open", () => {
    backoff = 1000;
    lastMessageAt = Date.now();
    health.connectedSinceTs = Date.now();
    subscribe("book", { depth: DEPTH });
    subscribe("trade", { snapshot: true });
    console.log("connected to Kraken");
  });
  ws.addEventListener("message", (ev) => {
    lastMessageAt = Date.now();
    const raw = String(ev.data);
    let msg;
    try {
      msg = JSON.parse(raw);
    } catch {
      return;
    }
    try {
      if (msg.channel === "book" && msg.data) onBook(raw, msg);
      else if (msg.channel === "trade" && msg.data) onTrades(msg);
      else if (msg.method === "subscribe" && msg.success === false) console.error(`subscribe refused: ${msg.error}`);
    } catch (e) {
      console.error(`message not handled: ${e.message}`);
    }
  });
  ws.addEventListener("error", () => {});
  ws.addEventListener("close", () => {
    ws = null;
    bookReady = false;
    health.resyncs++;
    console.warn(`disconnected, retrying in ${backoff / 1000}s`);
    setTimeout(connect, backoff);
    backoff = Math.min(backoff * 2, 30_000);
  });
}

connect();
setInterval(send, EVERY_MS);
