// ============================================================
//  BTCUSDT Live Price Server — WebSocket edition
//  Zero dependencies — Node.js 18+ (koi npm install nahi)
//
//  PRIMARY  : WebSocket streams (sub-second, push)
//             Binance -> OKX -> Bybit (failover)
//  FALLBACK : REST polling (agar WS dono taraf se block ho)
//             Binance -> OKX -> Bybit
//
//  Chalane ka tareeqa:  node server.js
//  Homedroid:           PORT env automatically milta hai
//  Local test:          http://localhost:3000
//
//  Endpoints:
//    GET /        -> live price page (browser, SSE se push)
//    GET /price   -> current snapshot (JSON)
//    GET /events  -> SSE stream
//    GET /health  -> health
// ============================================================
'use strict';

const http = require('http');
const fs = require('fs');
const path = require('path');
const { SimpleWS } = require('./ws-client');

const PORT = Number(process.env.PORT || 3000);
const HOST = process.env.HOST || '0.0.0.0';
const SYMBOL = (process.env.SYMBOL || 'BTCUSDT').toUpperCase();
const POLL_MS = Number(process.env.POLL_MS || 5000);           // REST fallback interval
const WS_STALE_MS = Number(process.env.WS_STALE_MS || 45000);  // WS itni der chup rahe to REST se confirm

// ---------- REST sources (24h stats + fallback price) ----------
const REST_SOURCES = [
  {
    name: 'Binance',
    url: () => `https://api.binance.com/api/v3/ticker/24hr?symbol=${SYMBOL}`,
    parse: (j) => ({
      price: Number(j.lastPrice),
      high24h: Number(j.highPrice),
      low24h: Number(j.lowPrice),
      changePct: Number(j.priceChangePercent),
    }),
  },
  {
    name: 'OKX',
    url: () => `https://www.okx.com/api/v5/market/ticker?instId=${SYMBOL.replace(/USDT$/, '-USDT')}`,
    parse: (j) => {
      const d = j.data && j.data[0];
      if (!d) throw new Error('OKX: empty data');
      const last = Number(d.last);
      const open = Number(d.open24h);
      return {
        price: last,
        high24h: Number(d.high24h),
        low24h: Number(d.low24h),
        changePct: open ? ((last - open) / open) * 100 : 0,
      };
    },
  },
  {
    name: 'Bybit',
    url: () => `https://api.bybit.com/v5/market/tickers?category=spot&symbol=${SYMBOL}`,
    parse: (j) => {
      const d = j.result && j.result.list && j.result.list[0];
      if (!d) throw new Error('Bybit: empty data');
      return {
        price: Number(d.lastPrice),
        high24h: Number(d.highPrice24h),
        low24h: Number(d.lowPrice24h),
        changePct: Number(d.price24hPcnt) * 100,
      };
    },
  },
];

// ---------- WebSocket sources ----------
const WS_SILENCE_MS = Number(process.env.WS_SILENCE_MS || 15000); // itni der koi msg na aaye to source badlo

const WS_SOURCES = [
  {
    name: 'Binance WS',
    url: () => `wss://stream.binance.com:9443/ws/${SYMBOL.toLowerCase()}@trade`,
    onMsg: (j) => {
      if (j.e === 'trade' && j.p) return { price: Number(j.p) };
      return null;
    },
  },
  {
    name: 'OKX WS',
    url: () => 'wss://ws.okx.com/ws/v5/public',   // port 443 (OKX ne 8443 retire kar diya)
    onOpen: (ws) => ws.send(JSON.stringify({
      op: 'subscribe',
      args: [{ channel: 'tickers', instId: SYMBOL.replace(/USDT$/, '-USDT') }],
    })),
    onMsg: (j) => {
      const d = j.data && j.data[0];
      if (d && d.last) return { price: Number(d.last) };
      return null;
    },
  },
  {
    name: 'Bybit WS',
    url: () => 'wss://stream.bybit.com/v5/public/spot',
    onOpen: (ws) => ws.send(JSON.stringify({
      op: 'subscribe',
      args: [`publicTrade.${SYMBOL}`],
    })),
    onMsg: (j) => {
      const t = j.data && j.data[0];
      if (j.topic && j.topic.startsWith('publicTrade') && t && t.p) return { price: Number(t.p) };
      return null;
    },
  },
];

// ---------- State ----------
let snapshot = null;            // { symbol, price, high24h, low24h, changePct, source, serverTime, ok, mode }
let activeWs = null;            // current SimpleWS instance
let wsName = null;
let wsIdx = 0;
let wsLastMsgAt = 0;
let wsReconnectTimer = null;
let wsHealthy = false;
let wsWatchdog = null;
let wsOpenAt = 0;
let wsAlreadyAdvanced = false;
const sseClients = new Set();

function broadcast(event, data) {
  const payload = `event: ${event}\ndata: ${JSON.stringify(data)}\n\n`;
  for (const res of sseClients) {
    try { res.write(payload); } catch { sseClients.delete(res); }
  }
}

function log(...args) {
  console.log(`[${new Date().toISOString()}]`, ...args);
}

// ---------- Publish snapshot ----------
function publish(update, sourceName, mode, opts = {}) {
  snapshot = {
    symbol: SYMBOL,
    price: update.price,
    high24h: update.high24h !== undefined ? update.high24h : (snapshot ? snapshot.high24h : null),
    low24h: update.low24h !== undefined ? update.low24h : (snapshot ? snapshot.low24h : null),
    changePct: update.changePct !== undefined ? update.changePct : (snapshot ? snapshot.changePct : null),
    source: sourceName,
    mode,                                  // 'ws' ya 'rest'
    serverTime: new Date().toISOString(),
    ok: true,
  };
  if (!opts.silent) broadcast('price', snapshot);
}

// Fail logs ko throttle karo (har source ka message zyada se zyada 60s mein ek baar)
const _lastLogAt = new Map();
function logThrottled(key, ...args) {
  const now = Date.now();
  if (now - (_lastLogAt.get(key) || 0) > 60000) {
    _lastLogAt.set(key, now);
    log(...args);
  }
}

// ---------- REST fetch (stats + fallback) ----------
async function fetchRest() {
  // wsHealthy ho to bhi 24h stats refresh karna zaroori hai
  for (const src of REST_SOURCES) {
    try {
      const res = await fetch(src.url(), { signal: AbortSignal.timeout(6000) });
      if (!res.ok) throw new Error('HTTP ' + res.status);
      const json = await res.json();
      const p = src.parse(json);
      if (!Number.isFinite(p.price) || p.price <= 0) throw new Error('invalid price');

      const wsFresh = wsHealthy && (Date.now() - wsLastMsgAt < WS_STALE_MS);
      if (wsFresh) {
        // WS price hi rahegi, sirf 24h stats bhar do — event tab hi bhejo jab stats badle
        const changed = !snapshot || p.high24h !== snapshot.high24h || p.low24h !== snapshot.low24h ||
          Math.abs((p.changePct || 0) - (snapshot.changePct || 0)) > 0.005;
        publish(
          { price: snapshot.price, high24h: p.high24h, low24h: p.low24h, changePct: p.changePct },
          snapshot.source, 'ws', { silent: !changed }
        );
      } else {
        // WS nahi chal raha — REST se price do
        publish(p, src.name + ' (REST)', 'rest');
      }
      return;
    } catch (err) {
      logThrottled('rest:' + src.name, 'REST', src.name, 'fail:', err.message);
    }
  }
  // sab fail
  if (snapshot && wsHealthy) return; // WS chal raha hai, koi masla nahi
  if (snapshot) broadcast('price', { ...snapshot, ok: false });
  else broadcast('status', { ok: false, message: 'no source reachable yet' });
}

// ---------- WebSocket connection manager ----------
function connectWS() {
  if (activeWs) { try { activeWs.close(); } catch {} activeWs = null; }
  if (wsReconnectTimer) { clearTimeout(wsReconnectTimer); wsReconnectTimer = null; }

  const src = WS_SOURCES[wsIdx % WS_SOURCES.length];
  wsName = src.name;
  log('WS connecting:', src.name);

  const ws = new SimpleWS(src.url());
  activeWs = ws;
  ws.connect();

  ws.on('open', () => {
    log('WS open:', src.name);
    wsOpenAt = Date.now();
    if (src.onOpen) { try { src.onOpen(ws); } catch (e) { log('WS onOpen err', e.message); } }
  });

  ws.on('message', (str) => {
    let j;
    try { j = JSON.parse(str); } catch { return; }
    const upd = src.onMsg(j);
    if (!upd || !Number.isFinite(upd.price) || upd.price <= 0) return;
    wsLastMsgAt = Date.now();
    wsHealthy = true;
    publish(upd, src.name, 'ws');
  });

  ws.on('close', (err) => {
    if (activeWs !== ws) return; // purana instance
    activeWs = null;
    wsHealthy = false;
    log('WS closed:', src.name, '-', err && err.message);
    if (!wsAlreadyAdvanced) wsIdx = (wsIdx + 1) % WS_SOURCES.length; // agla source try karo
    wsAlreadyAdvanced = false;
    wsReconnectTimer = setTimeout(connectWS, 3000);
  });

  // Watchdog: connect ho gaya lekin data nahi aa raha -> source badlo
  if (wsWatchdog) clearInterval(wsWatchdog);
  wsWatchdog = setInterval(() => {
    if (activeWs !== ws || !ws.handshakeDone) return;
    if (Date.now() - Math.max(wsLastMsgAt, wsOpenAt) > WS_SILENCE_MS) {
      log('WS silent too long:', src.name, '- switching source');
      wsHealthy = false;
      wsAlreadyAdvanced = true; // close handler dobara advance na kare
      try { ws.close(); } catch {}
    }
  }, 5000);
}

// ---------- HTTP server ----------
// index.html project ke root mein hai (koi sub-folder nahi) —
// is se GitHub par upload aur deploy dono aasan ho jate hain.
const INDEX_FILE = path.join(__dirname, 'index.html');

const server = http.createServer((req, res) => {
  const url = new URL(req.url, `http://${req.headers.host || 'localhost'}`);

  if (url.pathname === '/' || url.pathname === '/index.html') {
    fs.readFile(INDEX_FILE, (err, buf) => {
      if (err) { res.writeHead(500); return res.end('index.html missing'); }
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-store' });
      res.end(buf);
    });
    return;
  }

  if (url.pathname === '/price') {
    if (!snapshot) { res.writeHead(503, { 'Content-Type': 'application/json' }); return res.end('{"ok":false}'); }
    res.writeHead(200, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' });
    return res.end(JSON.stringify(snapshot));
  }

  if (url.pathname === '/events') {
    res.writeHead(200, {
      'Content-Type': 'text/event-stream',
      'Cache-Control': 'no-cache',
      Connection: 'keep-alive',
      'X-Accel-Buffering': 'no',
    });
    res.write('retry: 3000\n\n');
    if (snapshot) res.write(`event: price\ndata: ${JSON.stringify(snapshot)}\n\n`);
    sseClients.add(res);
    req.on('close', () => sseClients.delete(res));
    return;
  }

  if (url.pathname === '/health') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    return res.end(JSON.stringify({
      up: true,
      clients: sseClients.size,
      hasData: !!snapshot,
      ws: { source: wsName, healthy: wsHealthy, lastMsgAgoMs: wsLastMsgAt ? Date.now() - wsLastMsgAt : null },
    }));
  }

  res.writeHead(404, { 'Content-Type': 'text/plain' });
  res.end('Not found');
});

// ---------- Boot ----------
server.listen(PORT, HOST, () => {
  log(`BTC ticker (WS) listening on http://${HOST}:${PORT}  (symbol: ${SYMBOL})`);
});

connectWS();                          // WebSocket primary
fetchRest();                          // shuru mein stats + fallback
setInterval(fetchRest, POLL_MS);      // stats refresh + REST fallback

// SSE keepalive
setInterval(() => {
  for (const res of sseClients) { try { res.write(': keepalive\n\n'); } catch { sseClients.delete(res); } }
}, 20000);
