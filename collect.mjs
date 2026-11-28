// Сборщик истории стакана: перекос ±1/2.5/5 % и стены стакана Binance (+ Hyperliquid для глубины).
// Запускается GitHub Actions, пишет data/<COIN>.json в ветку `data` этого репозитория.
import { execSync } from 'node:child_process';
import fs from 'node:fs';

const SYMS = ['BTC', 'ETH', 'SOL', 'XRP', 'DOGE', 'BNB', 'HYPE', 'SUI', 'LINK', 'AVAX'];
const DUR = +(process.env.DURATION_SEC || 600);   // сколько секунд работает один запуск
const STEP = 60;                                  // снимок раз в минуту
const PUBLISH_EVERY = 180;                        // публикация в ветку data раз в 3 минуты
const PREV = process.env.PREV_DIR || 'prev/data';
const OUT = process.env.OUT_DIR || 'out/data';
const IMB_KEEP = 7 * 86400, WALL_KEEP = 3 * 86400, WALL_EVERY = 300;
const BUCKET = 0.05, MULT = 3, PCS = [1, 2.5, 5, 10, 25];

const sleep = ms => new Promise(r => setTimeout(r, ms));
const log = (...a) => console.log(new Date().toISOString(), ...a);

async function j(url, opt) {
  for (let i = 0; i < 3; i++) {
    try {
      const r = await fetch(url, opt);
      if (r.ok) return await r.json();
      if (r.status === 429 || r.status >= 500) { await sleep(3000 * (i + 1)); continue; }
      throw new Error(`${url} → HTTP ${r.status}`);
    } catch (e) { if (i === 2) throw e; await sleep(1500); }
  }
  throw new Error(`${url} → нет ответа`);
}
const BN = ['https://data-api.binance.vision', 'https://api.binance.com'];
async function bnDepth(sym) {
  let err;
  for (const b of BN) {
    try {
      const d = await j(`${b}/api/v3/depth?symbol=${sym}USDT&limit=5000`);
      return { bids: d.bids.map(([p, q]) => [+p, +q]), asks: d.asks.map(([p, q]) => [+p, +q]) };
    } catch (e) { err = e; }
  }
  throw err;
}
async function hlBook(coin, n) {
  const d = await j('https://api.hyperliquid.xyz/info', {
    method: 'POST', headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ type: 'l2Book', coin, nSigFigs: n }),
  });
  const [b, a] = d.levels;
  return { bids: b.map(x => [+x.px, +x.sz]), asks: a.map(x => [+x.px, +x.sz]) };
}
const withRange = b => ({ ...b, lo: Math.min(...b.bids.map(x => x[0])), hi: Math.max(...b.asks.map(x => x[0])) });
const covers = (b, price, pc) => b && b.lo <= price * (1 - pc / 100) && b.hi >= price * (1 + pc / 100);
const nice = x => { const e = 10 ** Math.floor(Math.log10(x)), m = x / e; return (m < 1.5 ? 1 : m < 3.5 ? 2 : m < 7.5 ? 5 : 10) * e; };
const median = a => { if (!a.length) return 0; const s = [...a].sort((x, y) => x - y); return s[s.length >> 1]; };

function imb(bk, price, pc) {
  const lo = price * (1 - pc / 100), hi = price * (1 + pc / 100);
  let b = 0, a = 0;
  for (const [p, q] of bk.bids) if (p >= lo) b += p * q;
  for (const [p, q] of bk.asks) if (p <= hi) a += p * q;
  return b + a ? (b - a) / (b + a) * 100 : 0;
}
// та же логика, что на сайте: стена = ступень в MULT раз крупнее соседних (±12 ступеней)
function walls(bk, price) {
  const step = nice(price * BUCKET / 100), m = new Map();
  const add = (arr, side) => {
    for (const [p, q] of arr) {
      const k = side === 0 ? Math.floor(p / step) * step : Math.ceil(p / step) * step;
      const key = side + ':' + k; const o = m.get(key) || { p: k, side, usd: 0 };
      o.usd += p * q; m.set(key, o);
    }
  };
  add(bk.bids, 0); add(bk.asks, 1);
  const all = [...m.values()], med = median(all.map(o => o.usd));
  const pick = side => {
    const arr = all.filter(o => o.side === side).sort((a, b) => a.p - b.p);
    return arr.map((o, i) => {
      const nb = arr.slice(Math.max(0, i - 12), i + 13).filter(x => x !== o).map(x => x.usd);
      return { ...o, score: o.usd / (median(nb) || med) };
    }).filter(o => o.score >= MULT && o.usd >= med * 1.5).sort((a, b) => b.usd - a.usd).slice(0, 12);
  };
  return [...pick(1), ...pick(0)].map(o => [+o.p.toPrecision(10), o.side, Math.round(o.usd / 1000) * 1000]);
}

const r2 = v => Math.round(v * 100) / 100;
const state = {};
for (const s of SYMS) {
  try { state[s] = JSON.parse(fs.readFileSync(`${PREV}/${s}.json`, 'utf8')); }
  catch { state[s] = { v: 1, imb: [], walls: [] }; }
}

async function snap(sym) {
  const bk = withRange(await bnDepth(sym));
  const price = (bk.bids[0][0] + bk.asks[0][0]) / 2;
  let h3 = null, h2 = null;
  if (PCS.some(pc => !covers(bk, price, pc))) {
    try {
      h3 = withRange(await hlBook(sym, 3));
      if (PCS.some(pc => !covers(bk, price, pc) && !covers(h3, price, pc))) h2 = withRange(await hlBook(sym, 2));
    } catch (e) { log(sym, 'Hyperliquid:', e.message); }
  }
  const vals = PCS.map(pc => {
    const src = covers(bk, price, pc) ? bk : covers(h3, price, pc) ? h3 : covers(h2, price, pc) ? h2 : (h2 || h3 || bk);
    return r2(imb(src, price, pc));
  });
  const now = Math.floor(Date.now() / 1000), t = Math.floor(now / 60) * 60, st = state[sym];
  if (st.imb.length && st.imb.at(-1)[0] === t) st.imb[st.imb.length - 1] = [t, ...vals];
  else st.imb.push([t, ...vals]);
  const tw = Math.floor(now / WALL_EVERY) * WALL_EVERY;
  if (!st.walls.length || st.walls.at(-1)[0] < tw) st.walls.push([tw, walls(bk, price)]);
  st.imb = st.imb.filter(r => r[0] >= now - IMB_KEEP);
  st.walls = st.walls.filter(r => r[0] >= now - WALL_KEEP);
  st.price = +price.toPrecision(8); st.updated = now;
}


function publish() {
  fs.mkdirSync(OUT, { recursive: true });
  for (const s of SYMS) fs.writeFileSync(`${OUT}/${s}.json`, JSON.stringify(state[s]));
  fs.writeFileSync(`${OUT}/index.json`, JSON.stringify({ updated: Math.floor(Date.now() / 1000), syms: SYMS }));
  const token = process.env.GH_TOKEN, repo = process.env.GITHUB_REPOSITORY;
  if (!token || !repo) { log('нет GH_TOKEN/GITHUB_REPOSITORY — файлы записаны только локально'); return; }
  const root = OUT.replace(/\/data$/, '');
  const sh = c => execSync(c, { cwd: root, stdio: 'pipe' });
  try {
    // ветка data всегда из одного коммита: старый перезаписывается, история репозитория не растёт
    fs.rmSync(`${root}/.git`, { recursive: true, force: true });
    sh('git init -q -b data');
    sh('git add -A');
    sh(`git -c user.name=collector -c user.email=41898282+github-actions[bot]@users.noreply.github.com commit -q -m "orderbook ${new Date().toISOString()}"`);
    sh(`git push -qf "https://x-access-token:${token}@github.com/${repo}.git" data`);
    log('опубликовано');
  } catch (e) { log('ошибка публикации:', String(e.stderr || e.message)); }
}

const start = Date.now(); let lastPub = 0, ok = 0, fail = 0;
while ((Date.now() - start) / 1000 < DUR) {
  const t0 = Date.now();
  for (const s of SYMS) {
    try { await snap(s); ok++; } catch (e) { fail++; log(s, 'ошибка:', e.message); }
  }
  log(`снимок: ok=${ok} ошибок=${fail}`);
  if ((Date.now() - lastPub) / 1000 >= PUBLISH_EVERY) { publish(); lastPub = Date.now(); }
  const wait = STEP * 1000 - (Date.now() - t0);
  if ((Date.now() - start) / 1000 + wait / 1000 >= DUR) break;
  if (wait > 0) await sleep(wait);
}
publish();
if (!ok) process.exit(1);
