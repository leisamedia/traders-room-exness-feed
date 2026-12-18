// Traders Room SA: Exness live price relay
// Keeps the Exness API key on the server. The website talks to this relay only.
//   GET  /health                       -> { ok, upstream }
//   GET  /api/instruments              -> { instruments: [{ name, group }] }
//   GET  /api/instrument/:name         -> { name, digits, description, category }
//   GET  /api/candles?instrument=XAUUSD&timeframe=M15&count=300 -> { candles: [{ time, open, high, low, close, volume }] }
//   WS   /stream   send {"subscribe":["XAUUSD"]}  receive {"type":"tick","instrument","bid","ask","time"}
// Docs: https://www.exness-api.com/trading/get-started

import http from 'node:http';
import { createHash, createPrivateKey, createPublicKey, sign } from 'node:crypto';
import WebSocket, { WebSocketServer } from 'ws';

const env = (name, fallback) => {
  const v = process.env[name];
  if (v === undefined || v === '') {
    if (fallback !== undefined) return fallback;
    throw new Error(`Set ${name}`);
  }
  return v;
};

const PORT = +env('PORT', '8080');
// Until the Exness secrets are added, the relay still starts and /health says what is missing.
let API_KEY, ACCOUNT_ID, GATEWAY, PRIVATE_KEY, CONFIG_ERROR = null;
try {
  API_KEY = env('EXN_API_KEY');
  ACCOUNT_ID = env('EXN_ACCOUNT_ID');
  if (!/^[1-9][0-9]*$/.test(ACCOUNT_ID)) throw new Error('EXN_ACCOUNT_ID must be the numeric trading account id');
  GATEWAY = originOf(env('EXN_DISCOVERY_BASE_URL'));
  PRIVATE_KEY = loadSigningKey(env('EXN_PRIVATE_KEY'));
} catch (e) {
  CONFIG_ERROR = e.message;
  console.warn('Not configured yet:', CONFIG_ERROR);
}
// Comma-separated list of sites allowed to read the feed, e.g. https://tradersroomsa.co.za. "*" allows any.
const ALLOWED_ORIGINS = env('ALLOWED_ORIGINS', '*').split(',').map((s) => s.trim()).filter(Boolean);
const USER_AGENT = 'TradersRoomSA-Relay/1.0';

// ---------- signing (Exness sign_version 1, Ed25519) ----------
function loadSigningKey(text) {
  const input = text.trim().replace(/\\n/g, '\n');
  let key;
  if (input.startsWith('-----BEGIN PRIVATE KEY-----')) {
    key = createPrivateKey(input);
  } else {
    if (!/^[0-9a-fA-F]{128}$/.test(input)) throw new Error('EXN_PRIVATE_KEY: expected 128 hex characters or a PKCS#8 PEM');
    const raw = Buffer.from(input, 'hex');
    key = createPrivateKey({
      key: Buffer.concat([Buffer.from('302e020100300506032b657004220420', 'hex'), raw.subarray(0, 32)]),
      format: 'der',
      type: 'pkcs8',
    });
    const pub = createPublicKey(key).export({ format: 'jwk' });
    if (!Buffer.from(pub.x ?? '', 'base64url').equals(raw.subarray(32))) throw new Error('EXN_PRIVATE_KEY: public half does not match');
  }
  if (key.asymmetricKeyType !== 'ed25519') throw new Error('EXN_PRIVATE_KEY must be an Ed25519 key');
  return key;
}

function originOf(value) {
  const u = new URL(value);
  if (u.protocol !== 'https:' || u.username || u.password || (u.pathname !== '/' && u.pathname !== '') || u.search || u.hash) {
    throw new Error('Expected an HTTPS base URL without a path, e.g. https://gateway.example');
  }
  return u.origin;
}

const EMPTY_HASH = createHash('sha256').update(Buffer.alloc(0)).digest('base64url');

export function signedGetHeaders(apiKey, privateKey, pathWithQuery, timestamp = Date.now()) {
  const payload = Buffer.from(JSON.stringify({
    api_key: apiKey,
    idempotency_key: '',
    timestamp,
    sign_version: 1,
    method: 'GET',
    path: pathWithQuery,
    body_hash: EMPTY_HASH,
  }), 'utf8');
  return {
    'EXN-API-KEY': apiKey,
    'EXN-IDEMPOTENCY-KEY': '',
    'EXN-TIMESTAMP': String(timestamp),
    'EXN-SIGN-VERSION': '1',
    'EXN-DATA': payload.toString('base64url'),
    'EXN-SIGN': sign(null, payload, privateKey).toString('base64url'),
  };
}

async function signedGet(host, pathWithQuery) {
  const res = await fetch(host + pathWithQuery, {
    headers: { ...signedGetHeaders(API_KEY, PRIVATE_KEY, pathWithQuery), 'User-Agent': USER_AGENT },
    redirect: 'error',
    signal: AbortSignal.timeout(15000),
  });
  const text = await res.text();
  let body;
  try { body = JSON.parse(text); } catch { body = { raw: text.slice(0, 300) }; }
  if (!res.ok) {
    const err = new Error(`Exness ${res.status} ${body.error_message || body.message || body.code || ''}`.trim());
    err.status = res.status;
    err.body = body;
    throw err;
  }
  return body;
}

// ---------- access point (cached, discovery is rate limited) ----------
let accessPoint = null;
let accessPointAt = 0;
async function getAccessPoint(force = false) {
  if (accessPoint && !force && Date.now() - accessPointAt < 6 * 3600e3) return accessPoint;
  const d = await signedGet(GATEWAY, `/v1/trading/access-point?account_id=${ACCOUNT_ID}`);
  if (typeof d.access_point !== 'string' || !d.access_point) throw new Error('Discovery response has no access_point');
  accessPoint = originOf(d.access_point);
  accessPointAt = Date.now();
  console.log('Access point resolved');
  return accessPoint;
}

async function apGet(pathWithQuery) {
  try {
    return await signedGet(await getAccessPoint(), pathWithQuery);
  } catch (e) {
    // A moved account answers 404/421/5xx from the old node: rediscover once.
    if (e.status && [404, 421, 502, 503].includes(e.status) && !pathWithQuery.includes('/candles')) {
      return signedGet(await getAccessPoint(true), pathWithQuery);
    }
    throw e;
  }
}

// ---------- small TTL cache ----------
const cache = new Map();
async function cached(key, ttlMs, fn) {
  const hit = cache.get(key);
  if (hit && hit.until > Date.now()) return hit.value;
  if (hit?.pending) return hit.pending;
  const pending = fn().then((value) => {
    cache.set(key, { value, until: Date.now() + ttlMs });
    return value;
  }).catch((e) => { cache.delete(key); throw e; });
  cache.set(key, { ...(hit || {}), pending, until: 0 });
  return pending;
}

// ---------- instruments ----------
const CCY = new Set(['USD', 'EUR', 'GBP', 'JPY', 'CHF', 'AUD', 'NZD', 'CAD', 'SGD', 'HKD', 'NOK', 'SEK', 'DKK', 'ZAR', 'MXN', 'TRY', 'PLN', 'HUF', 'CZK', 'CNH', 'THB', 'ILS', 'INR', 'BRL', 'KES', 'NGN', 'AED', 'SAR', 'QAR', 'KWD', 'BHD', 'OMR', 'JOD', 'MAD', 'IDR', 'KRW', 'TWD', 'PHP', 'MYR', 'RUB', 'UAH', 'KZT', 'HRK', 'RON', 'GEL', 'AZN', 'BDT', 'PKR', 'LKR', 'VND', 'CLP', 'COP', 'ARS', 'PEN', 'EGP', 'TND', 'XOF', 'XAF', 'GHS', 'UGX', 'TZS', 'ZMW', 'MUR', 'BWP', 'NAD', 'UZS']);
const CRYPTO = /^(BTC|ETH|LTC|XRP|BCH|ADA|DOT|SOL|DOGE|LINK|UNI|AVAX|BNB|XLM|XTZ|TRX|MATIC|SHIB|ATOM|AAVE|FIL|ALGO|NEAR|APT|ARB|OP|SUI|TON|PEPE|ETC|EOS|ZEC|DASH|XMR|BAT|ENJ|SNX|COMP|MKR|SAND|MANA|AXS|CRV|YFI|SUSHI|1INCH|GRT|FTM|KSM|ICP|HBAR|VET|THETA|EGLD|ZIL|CHZ|QTUM|IOTA|NEO|WAVES|BTT)/;
const METALS = /^(XAU|XAG|XPT|XPD|XCU|COPPER|GOLD|SILVER)/;
const ENERGY = /^(USOIL|UKOIL|XBR|XTI|XNG|NGAS|BRENT|WTI|CL|NG)/;
const INDEX = /^(US30|US500|USTEC|US100|US2000|NAS100|SPX|DJ30|DE30|DE40|GER|UK100|FR40|EU50|STOXX|JP225|JPN225|HK50|AUS200|AU200|CN50|CHINA50|IN50|ES35|IT40|NL25|SWI20|CH20|SG30|TW50|VIX|DXY|USDX)/;

function groupOf(name) {
  const n = name.toUpperCase().replace(/[._-].*$/, '').replace(/M$/, '');
  if (METALS.test(n)) return 'Metals';
  if (ENERGY.test(n)) return 'Energies';
  if (INDEX.test(n)) return 'Indices';
  if (CRYPTO.test(n)) return 'Crypto';
  if (n.length === 6 && CCY.has(n.slice(0, 3)) && CCY.has(n.slice(3))) return 'Forex';
  return 'Stocks';
}

const CATEGORY_TO_GROUP = { forex: 'Forex', metals: 'Metals', energies: 'Energies', energy: 'Energies', indices: 'Indices', index: 'Indices', crypto: 'Crypto', cryptocurrencies: 'Crypto', stocks: 'Stocks', stock: 'Stocks' };

const getInstruments = () => cached('instruments', 30 * 60e3, async () => {
  // tradable_only=true leaves out the Stocks category, which the public API does not serve market data for.
  const d = await apGet(`/v1/configuration/accounts/${ACCOUNT_ID}/instruments?tradable_only=true`);
  const names = Array.isArray(d.instruments) ? d.instruments : [];
  return names.map((name) => ({ name, group: groupOf(name) })).sort((a, b) => a.name.localeCompare(b.name));
});

const getCondition = (name) => cached('cond:' + name, 6 * 3600e3, async () => {
  const c = await apGet(`/v1/configuration/accounts/${ACCOUNT_ID}/instruments/${encodeURIComponent(name)}/conditions`);
  const cat = String(c.category || '').toLowerCase();
  return {
    name,
    digits: Number.isFinite(+c.point_digits) ? +c.point_digits : null,
    description: c.description || '',
    category: c.category || '',
    group: CATEGORY_TO_GROUP[cat] || groupOf(name),
  };
});

// ---------- candles ----------
const TIMEFRAMES = { M1: 60, M5: 300, M15: 900, M30: 1800, H1: 3600, H4: 14400, D1: 86400, W1: 604800 };
const NAME_RE = /^[A-Za-z0-9._-]{1,11}$/;

async function getCandles(instrument, timeframe, count) {
  const sec = TIMEFRAMES[timeframe];
  // Anchor "from" at the start of the next bar and count backwards: the newest `count` candles.
  const from = new Date((Math.floor(Date.now() / 1000 / sec) + 1) * sec * 1000).toISOString().replace('.000Z', 'Z');
  const q = new URLSearchParams({ instrument, timeframe, price_type: 'bid', from, count: String(-count) });
  const ttl = Math.min(15000, sec * 1000 / 4);
  return cached(`c:${instrument}:${timeframe}:${count}`, ttl, async () => {
    const d = await apGet(`/v1/market-data/accounts/${ACCOUNT_ID}/candles?${q}`);
    const list = Array.isArray(d.candles) ? d.candles : [];
    return list.map((c) => {
      const p = c.bid || c;
      return { time: Math.floor(Date.parse(c.time) / 1000), open: +p.open, high: +p.high, low: +p.low, close: +p.close, volume: +c.volume || 0 };
    }).filter((c) => Number.isFinite(c.time) && Number.isFinite(c.close));
  });
}

// ---------- live ticks: one upstream socket, many browsers ----------
const clients = new Set(); // { ws, subs:Set }
const lastTick = new Map();
let up = null;
let upReady = false;
let upSubs = new Set();
let upBackoff = 1000;
let upStatus = 'idle';

function wantedInstruments() {
  const s = new Set();
  for (const c of clients) for (const i of c.subs) s.add(i);
  return s;
}

async function connectUpstream() {
  if (up || wantedInstruments().size === 0) return;
  upStatus = 'connecting';
  try {
    const ap = await getAccessPoint();
    const path = `/v1/server-events/accounts/${ACCOUNT_ID}/ws/ticks`;
    const url = ap.replace(/^https:/, 'wss:') + path;
    const ws = new WebSocket(url, 'exness-ws-protocol', {
      headers: { ...signedGetHeaders(API_KEY, PRIVATE_KEY, path), 'User-Agent': USER_AGENT },
      handshakeTimeout: 10000,
      perMessageDeflate: false,
    });
    up = ws;
    upReady = false;
    upSubs = new Set();
    ws.on('open', () => {
      upReady = true;
      upStatus = 'live';
      upBackoff = 1000;
      console.log('Upstream ticks connected');
      syncSubscriptions();
    });
    ws.on('message', (raw) => {
      let m;
      try { m = JSON.parse(raw.toString()); } catch { return; }
      const ticks = Array.isArray(m) ? m : Array.isArray(m.ticks) ? m.ticks : [m.payload && m.payload.instrument ? m.payload : m];
      for (const t of ticks) {
        if (!t || !t.instrument || t.bid === undefined) continue;
        const tick = { type: 'tick', instrument: t.instrument, bid: +t.bid, ask: +t.ask, time: t.timestamp ? Date.parse(t.timestamp) : Date.now() };
        lastTick.set(t.instrument, tick);
        const msg = JSON.stringify(tick);
        for (const c of clients) if (c.subs.has(t.instrument) && c.ws.readyState === 1) c.ws.send(msg);
      }
      if (m.error || m.error_code) console.warn('Upstream message:', JSON.stringify(m).slice(0, 300));
    });
    ws.on('unexpected-response', (_req, res) => {
      console.warn('Upstream handshake refused: HTTP', res.statusCode);
      if (res.statusCode === 404 || res.statusCode === 421) accessPoint = null;
    });
    ws.on('error', (e) => console.warn('Upstream error:', e.message));
    ws.on('close', (code) => {
      console.warn('Upstream closed', code);
      up = null;
      upReady = false;
      upStatus = 'reconnecting';
      if (wantedInstruments().size) setTimeout(connectUpstream, upBackoff);
      else upStatus = 'idle';
      upBackoff = Math.min(upBackoff * 2, 60000);
    });
  } catch (e) {
    console.warn('Upstream connect failed:', e.message);
    up = null;
    upStatus = 'reconnecting';
    if (wantedInstruments().size) setTimeout(connectUpstream, upBackoff);
    upBackoff = Math.min(upBackoff * 2, 60000);
  }
}

let subSeq = 0;
function syncSubscriptions() {
  if (!up || !upReady) return;
  const want = wantedInstruments();
  const add = [...want].filter((i) => !upSubs.has(i));
  const drop = [...upSubs].filter((i) => !want.has(i));
  if (add.length) {
    up.send(JSON.stringify({ id: 'trsa-' + ++subSeq, subscribe: { event: 'ticks', instruments: add, 'send-last-ticks-on-subscribe': true } }));
    add.forEach((i) => upSubs.add(i));
  }
  if (drop.length) {
    up.send(JSON.stringify({ id: 'trsa-' + ++subSeq, unsubscribe: { event: 'ticks', instruments: drop } }));
    drop.forEach((i) => upSubs.delete(i));
  }
  if (!want.size) { up.close(1000); }
}

// ---------- HTTP ----------
function corsOrigin(req) {
  const o = req.headers.origin;
  if (!o) return null;
  if (ALLOWED_ORIGINS.includes('*') || ALLOWED_ORIGINS.includes(o)) return o;
  return null;
}

function send(res, req, status, body) {
  const o = corsOrigin(req);
  res.writeHead(status, {
    'Content-Type': 'application/json; charset=utf-8',
    'Cache-Control': 'no-store',
    ...(o ? { 'Access-Control-Allow-Origin': o, Vary: 'Origin' } : {}),
  });
  res.end(JSON.stringify(body));
}

const server = http.createServer(async (req, res) => {
  const url = new URL(req.url, 'http://x');
  if (req.method === 'OPTIONS') {
    const o = corsOrigin(req);
    res.writeHead(204, o ? { 'Access-Control-Allow-Origin': o, 'Access-Control-Allow-Methods': 'GET', 'Access-Control-Max-Age': '86400', Vary: 'Origin' } : {});
    return res.end();
  }
  if (req.method !== 'GET') return send(res, req, 405, { error: 'GET only' });
  if (req.headers.origin && !corsOrigin(req)) return send(res, req, 403, { error: 'Origin not allowed' });
  try {
    if (url.pathname === '/' || url.pathname === '/health') {
      if (CONFIG_ERROR) return send(res, req, 200, { ok: false, configured: false, missing: CONFIG_ERROR });
      return send(res, req, 200, { ok: true, configured: true, upstream: upStatus, viewers: clients.size });
    }
    if (CONFIG_ERROR) return send(res, req, 503, { error: 'Exness feed not configured yet' });
    if (url.pathname === '/api/instruments') {
      return send(res, req, 200, { instruments: await getInstruments() });
    }
    const m = url.pathname.match(/^\/api\/instrument\/([A-Za-z0-9._-]{1,11})$/);
    if (m) return send(res, req, 200, await getCondition(m[1]));
    if (url.pathname === '/api/candles') {
      const instrument = url.searchParams.get('instrument') || '';
      const timeframe = (url.searchParams.get('timeframe') || 'M15').toUpperCase();
      const count = Math.max(10, Math.min(1000, +url.searchParams.get('count') || 300));
      if (!NAME_RE.test(instrument)) return send(res, req, 400, { error: 'Bad instrument' });
      if (!TIMEFRAMES[timeframe]) return send(res, req, 400, { error: 'Timeframe must be one of ' + Object.keys(TIMEFRAMES).join(', ') });
      return send(res, req, 200, { instrument, timeframe, candles: await getCandles(instrument, timeframe, count) });
    }
    return send(res, req, 404, { error: 'Not found' });
  } catch (e) {
    console.warn(url.pathname, e.message);
    return send(res, req, e.status === 404 ? 404 : 502, { error: e.message, code: e.body?.error_message || e.body?.code });
  }
});

const wss = new WebSocketServer({ noServer: true, maxPayload: 4096 });
server.on('upgrade', (req, socket, head) => {
  const url = new URL(req.url, 'http://x');
  if (CONFIG_ERROR || url.pathname !== '/stream' || (req.headers.origin && !corsOrigin(req))) {
    socket.write('HTTP/1.1 403 Forbidden\r\n\r\n');
    return socket.destroy();
  }
  wss.handleUpgrade(req, socket, head, (ws) => wss.emit('connection', ws));
});

wss.on('connection', (ws) => {
  const c = { ws, subs: new Set() };
  clients.add(c);
  ws.send(JSON.stringify({ type: 'status', upstream: upStatus }));
  ws.on('message', (raw) => {
    let m;
    try { m = JSON.parse(raw.toString()); } catch { return; }
    if (Array.isArray(m.subscribe)) {
      // Each browser follows a handful of symbols at a time (the chart plus the quote strip).
      c.subs = new Set(m.subscribe.filter((s) => typeof s === 'string' && NAME_RE.test(s)).slice(0, 12));
      for (const i of c.subs) { const t = lastTick.get(i); if (t) ws.send(JSON.stringify(t)); }
      if (!up) connectUpstream(); else syncSubscriptions();
    }
  });
  ws.on('close', () => { clients.delete(c); syncSubscriptions(); });
  const ping = setInterval(() => ws.readyState === 1 && ws.ping(), 25000);
  ws.on('close', () => clearInterval(ping));
});

server.listen(PORT, () => console.log(`Exness relay listening on :${PORT}`));
