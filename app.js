import { createConnection } from "./conn.js";
// Market Pulse: one multiplexed WebSocket, state updated on every message,
// DOM painted at most once per animation frame (so bursts never block the UI).
const SYMBOLS = ["btcusdt", "ethusdt", "solusdt", "bnbusdt", "xrpusdt", "adausdt"];
const HOSTS = ["wss://data-stream.binance.vision/stream", "wss://stream.binance.com:9443/stream"];
const $ = (id) => document.getElementById(id);
const fmt = (n, d) => n.toLocaleString("en-US", { minimumFractionDigits: d, maximumFractionDigits: d });
const dec = (p) => (p >= 100 ? 2 : p >= 1 ? 3 : 5);

const state = {
  sel: "btcusdt",
  t: Object.fromEntries(SYMBOLS.map((s) => [s, { price: 0, last: 0, chg: 0 }])),
  series: Object.fromEntries(SYMBOLS.map((s) => [s, []])), // [time, price], last 5 min
  book: { bids: [], asks: [] },
  tape: [],
  msgs: 0, lat: 0, dirty: new Set(),
};

// ---------- WebSocket with backoff + host fallback + stall watchdog (conn.js) ----------
function streams() {
  return [...SYMBOLS.flatMap((s) => [`${s}@miniTicker`, `${s}@aggTrade`]), `${state.sel}@depth20@100ms`].join("/");
}
const conn = createConnection({
  hosts: HOSTS, url: streams, onMessage: onMsg,
  onStatus: ({ live, fresh }) => {
    setStatus(live, live ? "live" : "reconnecting…");
    document.body.classList.toggle("stale", !live); // old book/tape must not look current
    // trades were missed while away: start the tape clean; depth20 sends a full
    // top-20 snapshot every 100ms, so the book refills from the first message
    if (fresh) { state.tape = []; state.book = { bids: [], asks: [] }; $("book").innerHTML = ""; $("tape").innerHTML = ""; }
  },
});
setInterval(conn.check, 1000);
function setStatus(on, txt) { $("dot").classList.toggle("on", on); $("status").textContent = txt; }

function onMsg({ stream, data }) {
  state.msgs++;
  const sym = stream.split("@")[0];
  if (data.E) state.lat = Math.max(0, Date.now() - data.E);
  if (stream.endsWith("@miniTicker")) {
    const t = state.t[sym], o = +data.o;
    t.last = t.price; t.price = +data.c; t.chg = ((t.price - o) / o) * 100;
    state.dirty.add(sym);
  } else if (stream.endsWith("@aggTrade")) {
    const p = +data.p, s = state.series[sym];
    s.push([data.T, p]);
    while (s.length && s[0][0] < data.T - 300000) s.shift();
    const t = state.t[sym]; t.last = t.price || p; t.price = p; state.dirty.add(sym);
    if (sym === state.sel) {
      state.tape.unshift({ p, q: +data.q, sell: data.m, time: data.T });
      state.tape.length = Math.min(state.tape.length, 18);
    }
  } else if (stream.includes("@depth")) {
    if (sym === state.sel) state.book = { bids: data.bids.slice(0, 10), asks: data.asks.slice(0, 10) };
  }
}

// ---------- Tickers ----------
const tickEls = {};
for (const s of SYMBOLS) {
  const b = document.createElement("button");
  b.className = "tk"; b.innerHTML = `<b>${s.replace("usdt", "").toUpperCase()}/USDT</b><span class="p">–</span> <small class="c"></small>`;
  b.onclick = () => select(s);
  $("tickers").append(b); tickEls[s] = b;
}
function select(s) {
  if (s === state.sel) return;
  // swap the depth subscription without reopening the socket
  conn.send({ method: "UNSUBSCRIBE", params: [`${state.sel}@depth20@100ms`], id: 1 });
  state.sel = s; state.tape = []; state.book = { bids: [], asks: [] };
  conn.send({ method: "SUBSCRIBE", params: [`${s}@depth20@100ms`], id: 2 });
  SYMBOLS.forEach((x) => state.dirty.add(x));
}

// ---------- Paper trading (idempotent order ids, local only) ----------
const acct = { pos: 0, cost: 0, seen: new Set(), orders: [] };
$("ticket").addEventListener("click", (e) => {
  const side = e.target.dataset?.side; if (!side) return;
  e.preventDefault();
  const id = crypto.randomUUID();
  placeOrder({ id, side, qty: +$("qty").value, sym: state.sel });
  placeOrder({ id, side, qty: +$("qty").value, sym: state.sel }); // a retried click: ignored by id
});
function placeOrder(o) {
  if (acct.seen.has(o.id) || !(o.qty > 0)) return;
  const px = state.t[o.sym].price; if (!px) return;
  acct.seen.add(o.id);
  if (acct.sym && acct.sym !== o.sym) { acct.pos = 0; acct.cost = 0; }
  acct.sym = o.sym;
  const q = o.side === "BUY" ? o.qty : -o.qty;
  acct.pos += q; acct.cost += q * px;
  acct.orders.unshift(`${new Date().toLocaleTimeString()} ${o.side} ${o.qty} ${o.sym.toUpperCase()} @ ${fmt(px, dec(px))}`);
  $("orders").innerHTML = acct.orders.slice(0, 20).map((x) => `<div>${x}</div>`).join("");
}

// ---------- Render loop ----------
const cv = $("chart"), ctx = cv.getContext("2d");
let frames = 0;
function draw() {
  frames++;
  for (const s of state.dirty) {
    const t = state.t[s], el = tickEls[s], d = dec(t.price);
    el.querySelector(".p").textContent = t.price ? fmt(t.price, d) : "–";
    const c = el.querySelector(".c");
    c.textContent = `${t.chg >= 0 ? "+" : ""}${t.chg.toFixed(2)}%`; c.className = "c " + (t.chg >= 0 ? "up" : "down");
    el.classList.toggle("sel", s === state.sel);
    if (t.last && t.price !== t.last) {
      el.classList.remove("flash-up", "flash-down"); void el.offsetWidth;
      el.classList.add(t.price > t.last ? "flash-up" : "flash-down");
    }
  }
  state.dirty.clear();
  drawChart(); drawBook(); drawTape(); drawPnl();
  requestAnimationFrame(draw);
}
function drawChart() {
  const dpr = devicePixelRatio || 1, w = cv.clientWidth, h = cv.clientHeight;
  if (cv.width !== w * dpr) { cv.width = w * dpr; cv.height = h * dpr; }
  ctx.setTransform(dpr, 0, 0, dpr, 0, 0); ctx.clearRect(0, 0, w, h);
  const s = state.series[state.sel];
  $("chartTitle").textContent = `${state.sel.toUpperCase()} · last 5 min · ${s.length} trades`;
  if (s.length < 2) return;
  let lo = Infinity, hi = -Infinity; for (const [, p] of s) { lo = Math.min(lo, p); hi = Math.max(hi, p); }
  const pad = (hi - lo) * 0.1 || 1, t0 = s[0][0], t1 = s[s.length - 1][0] || t0 + 1;
  const x = (t) => ((t - t0) / (t1 - t0 || 1)) * (w - 84), y = (p) => h - 10 - ((p - lo + pad) / (hi - lo + 2 * pad)) * (h - 20);
  const up = s[s.length - 1][1] >= s[0][1], col = up ? "#16c784" : "#ea3943";
  ctx.beginPath(); s.forEach(([t, p], i) => (i ? ctx.lineTo(x(t), y(p)) : ctx.moveTo(x(t), y(p))));
  ctx.strokeStyle = col; ctx.lineWidth = 1.5; ctx.stroke();
  ctx.lineTo(x(t1), h); ctx.lineTo(0, h); ctx.closePath(); ctx.fillStyle = up ? "rgba(22,199,132,.08)" : "rgba(234,57,67,.08)"; ctx.fill();
  const last = s[s.length - 1][1], d = dec(last);
  ctx.fillStyle = "#8b95a7"; ctx.font = "11px ui-monospace,Menlo,monospace";
  ctx.fillText(fmt(hi, d), w - 78, 12); ctx.fillText(fmt(lo, d), w - 78, h - 4);
  ctx.fillStyle = col; ctx.fillText(fmt(last, d), w - 78, y(last) + 4);
}
function drawBook() {
  const { bids, asks } = state.book; if (!bids.length) return;
  const max = Math.max(...bids.map((b) => +b[1]), ...asks.map((a) => +a[1]));
  const d = dec(+bids[0][0]);
  const row = ([p, q], side) => `<tr><td class="${side}"><span>${fmt(+p, d)}</span></td><td><span>${(+q).toFixed(4)}</span><i class="bar" style="width:${(q / max) * 100}%;background:var(--${side})"></i></td></tr>`;
  const spread = +asks[0][0] - +bids[0][0];
  $("book").innerHTML = asks.slice(0, 8).reverse().map((a) => row(a, "down")).join("") +
    `<tr><td colspan="2" style="text-align:center;color:var(--muted)">spread ${fmt(spread, d)}</td></tr>` +
    bids.slice(0, 8).map((b) => row(b, "up")).join("");
}
function drawTape() {
  if (!state.tape.length) return;
  const d = dec(state.tape[0].p);
  $("tape").innerHTML = state.tape.map((t) => `<tr><td>${new Date(t.time).toLocaleTimeString()}</td><td class="${t.sell ? "down" : "up"}">${fmt(t.p, d)}</td><td>${t.q.toFixed(4)}</td><td>${t.sell ? "SELL" : "BUY"}</td></tr>`).join("");
}
function drawPnl() {
  if (!acct.sym) return;
  const px = state.t[acct.sym].price, pnl = acct.pos * px - acct.cost;
  $("pos").textContent = `${acct.pos.toFixed(4)} ${acct.sym.replace("usdt", "").toUpperCase()}`;
  $("pnl").textContent = fmt(pnl, 2); $("pnl").className = pnl >= 0 ? "up" : "down";
}
setInterval(() => {
  $("mps").textContent = state.msgs; $("fps").textContent = frames;
  $("lat").textContent = state.lat ? `${state.lat} ms` : "–"; state.msgs = 0; frames = 0;
}, 1000);

conn.open(); requestAnimationFrame(draw);
