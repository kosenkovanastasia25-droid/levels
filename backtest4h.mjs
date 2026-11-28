// Бэктест стратегий на 4ч таймфрейме: 3 года, USDT-M фьючерсы Binance (data.binance.vision).
// Свечи 4h + открытый интерес (metrics, 5m → значение на закрытии 4h свечи).
// Обучение — первые 2 года, проверка — последний год. Пишет results4h.json в ветку `backtest4h`:
// результаты всех схем + все сделки выбранной стратегии (для точек входа на графике сайта).
import fs from 'node:fs';
import { execSync } from 'node:child_process';

const SYMS = (process.env.SYMS || 'BTCUSDT,ETHUSDT,SOLUSDT,XRPUSDT,BNBUSDT,DOGEUSDT,LINKUSDT').split(',');
const YEARS = +(process.env.YEARS || 3);
const TEST_DAYS = +(process.env.TEST_DAYS || 365);
const COST = +(process.env.COST_PCT || 0.12) / 100;
const BASE = 'https://data.binance.vision/data/futures/um';
const TMP = '/tmp/bt4';
const OUT = process.env.OUT_DIR || 'out4';
const H4 = 4 * 3600e3;
fs.mkdirSync(TMP, { recursive: true });
const sleep = ms => new Promise(r => setTimeout(r, ms));
const log = (...a) => console.log(new Date().toISOString().slice(11, 19), ...a);

const now = Date.now(), start = now - YEARS * 365 * 86400e3;
const months = [], days = [];
{ const d = new Date(start); d.setUTCDate(1); const cur = new Date(now); const curKey = cur.toISOString().slice(0, 7);
  while (d.toISOString().slice(0, 7) < curKey) { months.push(d.toISOString().slice(0, 7)); d.setUTCMonth(d.getUTCMonth() + 1); }
  const md = new Date(Date.UTC(cur.getUTCFullYear(), cur.getUTCMonth(), 1));
  for (let t = md.getTime(); t < now - 86400e3; t += 86400e3) days.push(new Date(t).toISOString().slice(0, 10)); }
const mDays = []; for (let t = start; t < now - 86400e3; t += 86400e3) mDays.push(new Date(t).toISOString().slice(0, 10));

async function getCsv(url) {
  const f = `${TMP}/${url.split('/').pop()}`;
  if (!fs.existsSync(f)) {
    for (let k = 0; k < 3; k++) {
      try {
        const r = await fetch(url);
        if (r.status === 404) return null;
        if (!r.ok) throw new Error('HTTP ' + r.status);
        fs.writeFileSync(f, Buffer.from(await r.arrayBuffer())); break;
      } catch (e) { if (k === 2) { log('не скачалось', url, e.message); return null; } await sleep(2000); }
    }
  }
  try { return execSync(`unzip -p "${f}"`, { maxBuffer: 1 << 29 }).toString(); } catch { return null; }
}
async function pool(items, n, fn) {
  const res = new Array(items.length); let i = 0;
  await Promise.all(Array.from({ length: n }, async () => { while (i < items.length) { const k = i++; res[k] = await fn(items[k], k); } }));
  return res;
}
const ts = s => { s = s.trim(); if (/^\d+$/.test(s)) { let n = +s; if (n > 1e14) n = Math.floor(n / 1000); return n; } return Date.parse(s.replace(' ', 'T') + 'Z'); };
const rows = txt => txt ? txt.split('\n').map(l => l.trim()).filter(l => l && /^[\d"]/.test(l)).map(l => l.split(',')) : [];

async function load(sym) {
  const urls = [...months.map(m => `${BASE}/monthly/klines/${sym}/4h/${sym}-4h-${m}.zip`), ...days.map(d => `${BASE}/daily/klines/${sym}/4h/${sym}-4h-${d}.zip`)];
  const kl = await pool(urls, 8, getCsv);
  const mt = await pool(mDays, 16, d => getCsv(`${BASE}/daily/metrics/${sym}/${sym}-metrics-${d}.zip`));
  const bars = new Map();
  for (const t of kl) for (const r of rows(t)) { const t0 = ts(r[0]); if (isFinite(t0) && t0 >= start) bars.set(t0, { t: t0, o: +r[1], h: +r[2], l: +r[3], c: +r[4], v: +r[5] }); }
  const oi = new Map();
  for (const t of mt) for (const r of rows(t)) { const t0 = ts(r[0]); if (isFinite(t0)) oi.set(Math.round(t0 / 300000) * 300000, +r[3]); }
  const arr = [...bars.values()].sort((a, b) => a.t - b.t);
  const oiAt = t => { for (let k = 0; k <= 6; k++) { const v = oi.get(t - k * 300000); if (v) return v; } return undefined; };
  for (const b of arr) b.oi = oiAt(b.t + H4);
  log(sym, `4h свечей ${arr.length}, точек OI ${oi.size}, OI на свечах ${arr.filter(b => b.oi).length}`);
  return { sym, bars: arr };
}

function features(bars) {
  const n = bars.length; const ema = (k, len) => { const a = 2 / (len + 1); let e = bars[0].c; for (const b of bars) { e = b.c * a + e * (1 - a); b[k] = e; } };
  ema('e50', 50); ema('e100', 100); ema('e200', 200);
  for (let i = 0; i < n; i++) {
    const b = bars[i], p = bars[i - 1];
    b.tr = p ? Math.max(b.h - b.l, Math.abs(b.h - p.c), Math.abs(b.l - p.c)) : b.h - b.l;
    let s = 0, c = 0; for (let j = Math.max(0, i - 13); j <= i; j++) { s += bars[j].tr; c++; } b.atr = s / c;
    b.doi = p && p.oi && b.oi ? (b.oi / p.oi - 1) * 100 : NaN;
  }
}
const hiN = (bs, i, L) => { let m = -Infinity; for (let j = Math.max(0, i - L); j < i; j++) m = Math.max(m, bs[j].h); return m; };
const loN = (bs, i, L) => { let m = Infinity; for (let j = Math.max(0, i - L); j < i; j++) m = Math.min(m, bs[j].l); return m; };

// сигнал на закрытии свечи i → вход по открытию i+1; стоп/цель/трейлинг проверяются по high/low
function simulate(bars, sig) {
  const trades = []; let busy = -1;
  for (let i = 210; i < bars.length - 1; i++) {
    if (i <= busy) continue;
    const s = sig(bars, i); if (!s) continue;
    const e = bars[i + 1].o, dir = s.dir; let stop = s.stop;
    const minRisk = 0.3 * bars[i].atr; if (dir * (e - stop) < minRisk) stop = e - dir * minRisk;
    const risk = dir * (e - stop); if (!(risk > 0)) continue;
    const target = s.tp ? e + dir * s.tp * risk : null;
    let exit = null, j = i + 1, why = 'время', st = stop;
    for (; j < bars.length && j <= i + s.maxH; j++) {
      const b = bars[j];
      if (dir > 0 ? b.l <= st : b.h >= st) { exit = st; why = st === stop ? 'стоп' : 'трейлинг'; break; }
      if (target != null && (dir > 0 ? b.h >= target : b.l <= target)) { exit = target; why = 'цель'; break; }
      if (s.trail) { const ns = dir > 0 ? b.c - s.trail * b.atr : b.c + s.trail * b.atr; if (dir * (ns - st) > 0) st = ns; }
    }
    if (exit == null) { j = Math.min(j, bars.length - 1); exit = bars[j].c; if (j === bars.length - 1 && j <= i + s.maxH) why = 'открыта'; }
    const R = dir * (exit - e) / risk - COST * e / risk;
    trades.push({ t: bars[i + 1].t, x: bars[j].t, dir, e: +e.toPrecision(8), sl: +stop.toPrecision(8), tp: target != null ? +target.toPrecision(8) : null, xp: +exit.toPrecision(8), R: Math.round(R * 100) / 100, why });
    busy = j;
  }
  return trades;
}
function stats(tr) {
  const n = tr.length; if (!n) return { n: 0, win: 0, avgR: 0, totalR: 0, pf: 0, maxDD: 0 };
  let w = 0, pos = 0, neg = 0, cum = 0, peak = 0, dd = 0;
  for (const t of [...tr].sort((a, b) => a.x - b.x)) { if (t.R > 0) { w++; pos += t.R; } else neg -= t.R; cum += t.R; peak = Math.max(peak, cum); dd = Math.max(dd, peak - cum); }
  const r2 = v => Math.round(v * 100) / 100;
  return { n, win: r2(w / n * 100), avgR: r2(cum / n), totalR: r2(cum), pf: r2(neg ? pos / neg : pos ? 99 : 0), maxDD: r2(dd) };
}
const grid = o => Object.entries(o).reduce((acc, [k, vs]) => acc.flatMap(a => vs.map(v => ({ ...a, [k]: v }))), [{}]);

const FAMILIES = [
  {
    id: 'flush', name: 'Выкуп ликвидаций по тренду', usesOI: true,
    desc: 'В восходящем тренде большая красная свеча с резким падением открытого интереса — выбило лонги с плечом. Покупка после такой «промывки». В нисходящем тренде зеркально: шорт после вылета шортов.',
    grid: grid({ ema: [50, 100], k: [1, 1.5], x: [1, 2, 3], tp: [2, 3] }),
    sig: p => (bs, i) => {
      const b = bs[i], e = b['e' + p.ema], rng = b.h - b.l; if (!(rng >= p.k * bs[i - 1].atr) || !(b.doi <= -p.x)) return null;
      if (b.c > e && b.c < b.o) return { dir: 1, stop: b.l - 0.3 * b.atr, tp: p.tp, maxH: 30 };
      if (b.c < e && b.c > b.o) return { dir: -1, stop: b.h + 0.3 * b.atr, tp: p.tp, maxH: 30 };
      return null;
    },
    rules: p => [
      `Тренд: цена закрытия выше средней EMA${p.ema} (4ч) — ищем только лонги, ниже — только шорты.`,
      `Свеча 4ч против тренда шире ${p.k}× среднего диапазона (ATR14).`,
      `Открытый интерес за эту свечу упал минимум на ${p.x} % — признак вынесенных позиций с плечом.`,
      `Вход по открытию следующей свечи по тренду. Стоп за экстремумом свечи-промывки (+0,3 ATR). Цель ${p.tp}R, максимум 5 дней в сделке.`,
    ],
  },
  {
    id: 'sweep_oi', name: 'Снятие ликвидности и возврат (с OI)', usesOI: true,
    desc: 'Свеча прокалывает максимум/минимум последних L свечей, открытый интерес падает, свеча закрывается обратно в диапазон. Вход против прокола.',
    grid: grid({ k: [1.2, 1.5, 2], x: [1, 2], L: [20, 50], tp: [2, 3] }),
    sig: p => (bs, i) => {
      const b = bs[i], rng = b.h - b.l; if (!(rng >= p.k * bs[i - 1].atr) || !(b.doi <= -p.x)) return null;
      if (b.l < loN(bs, i, p.L) && (b.c - b.l) / rng >= 0.5) return { dir: 1, stop: b.l - 0.2 * b.atr, tp: p.tp, maxH: 30 };
      if (b.h > hiN(bs, i, p.L) && (b.h - b.c) / rng >= 0.5) return { dir: -1, stop: b.h + 0.2 * b.atr, tp: p.tp, maxH: 30 };
      return null;
    },
    rules: p => [
      `Свеча 4ч шире ${p.k}× ATR14 прокалывает минимум (максимум) последних ${p.L} свечей (${Math.round(p.L * 4 / 24)} дн.).`,
      `Открытый интерес за свечу упал минимум на ${p.x} %.`,
      'Свеча закрылась обратно: хвост прокола не меньше половины её длины.',
      `Вход против прокола, стоп за тенью (+0,2 ATR), цель ${p.tp}R, максимум 5 дней.`,
    ],
  },
  {
    id: 'sweep', name: 'Снятие ликвидности и возврат (только цена)', usesOI: false,
    desc: 'То же без открытого интереса: прокол экстремума за L свечей и закрытие обратно с длинной тенью.',
    grid: grid({ k: [1.2, 1.5, 2], L: [20, 50], tp: [2, 3], w: [0.5, 0.65] }),
    sig: p => (bs, i) => {
      const b = bs[i], rng = b.h - b.l; if (!(rng >= p.k * bs[i - 1].atr)) return null;
      if (b.l < loN(bs, i, p.L) && (b.c - b.l) / rng >= p.w) return { dir: 1, stop: b.l - 0.2 * b.atr, tp: p.tp, maxH: 30 };
      if (b.h > hiN(bs, i, p.L) && (b.h - b.c) / rng >= p.w) return { dir: -1, stop: b.h + 0.2 * b.atr, tp: p.tp, maxH: 30 };
      return null;
    },
    rules: p => [
      `Свеча 4ч шире ${p.k}× ATR14 прокалывает минимум (максимум) последних ${p.L} свечей.`,
      `Хвост прокола не меньше ${Math.round(p.w * 100)} % длины свечи (закрылась обратно в диапазон).`,
      `Вход против прокола, стоп за тенью (+0,2 ATR), цель ${p.tp}R, максимум 5 дней.`,
    ],
  },
  {
    id: 'cascade', name: 'Каскад ликвидаций — продолжение', usesOI: true,
    desc: 'Большая свеча с резким падением открытого интереса закрывается у экстремума. Вход по направлению свечи.',
    grid: grid({ k: [1.5, 2], x: [1, 2, 3], m: [1, 1.5], tp: [2, 3] }),
    sig: p => (bs, i) => {
      const b = bs[i], rng = b.h - b.l; if (!(rng >= p.k * bs[i - 1].atr) || !(b.doi <= -p.x)) return null;
      if ((b.h - b.c) / rng <= 0.25 && b.c > b.o) return { dir: 1, stop: b.c - p.m * b.atr, tp: p.tp, maxH: 12 };
      if ((b.c - b.l) / rng <= 0.25 && b.c < b.o) return { dir: -1, stop: b.c + p.m * b.atr, tp: p.tp, maxH: 12 };
      return null;
    },
    rules: p => [
      `Свеча 4ч шире ${p.k}× ATR14, открытый интерес за неё упал минимум на ${p.x} %.`,
      'Свеча закрылась в крайней четверти диапазона по направлению движения.',
      `Вход по направлению свечи, стоп ${p.m}× ATR, цель ${p.tp}R, максимум 2 дня.`,
    ],
  },
  {
    id: 'breakout', name: 'Пробой уровня с трейлинг-стопом', usesOI: false,
    desc: 'Закрытие выше максимума (ниже минимума) последних N свечей по тренду EMA. Стоп по ATR, дальше трейлинг — даём тренду идти.',
    grid: grid({ N: [20, 55], ema: [0, 100], sl: [1.5, 2.5], trail: [2, 3] }),
    sig: p => (bs, i) => {
      const b = bs[i];
      if (b.c > hiN(bs, i, p.N) && (!p.ema || b.c > b['e' + p.ema])) return { dir: 1, stop: b.c - p.sl * b.atr, tp: null, trail: p.trail, maxH: 180 };
      if (b.c < loN(bs, i, p.N) && (!p.ema || b.c < b['e' + p.ema])) return { dir: -1, stop: b.c + p.sl * b.atr, tp: null, trail: p.trail, maxH: 180 };
      return null;
    },
    rules: p => [
      `Свеча 4ч закрылась выше максимума последних ${p.N} свечей (${Math.round(p.N * 4 / 24)} дн.) — лонг; ниже минимума — шорт.`,
      p.ema ? `Фильтр тренда: лонги только выше EMA${p.ema}, шорты только ниже.` : 'Без фильтра тренда.',
      `Начальный стоп ${p.sl}× ATR14 от входа. Дальше стоп подтягивается на ${p.trail}× ATR от цены закрытия каждой свечи. Цели нет — выход по стопу, максимум 30 дней.`,
    ],
  },
];

const data = [];
for (const s of SYMS) { const d = await load(s); if (d.bars.length < 1500) { log(s, 'мало данных'); continue; } features(d.bars); data.push(d); }
if (!data.length) process.exit(1);
const t1 = Math.max(...data.map(d => d.bars.at(-1).t)), cut = t1 - TEST_DAYS * 86400e3;
const t0 = Math.min(...data.map(d => d.bars[0].t));

const families = []; let chosen = null;
for (const F of FAMILIES) {
  const all = [];
  for (const p of F.grid) {
    const per = data.map(d => ({ sym: d.sym, tr: simulate(d.bars, F.sig(p)) }));
    const tr = per.flatMap(x => x.tr);
    all.push({ p, per, train: stats(tr.filter(t => t.t < cut)), test: stats(tr.filter(t => t.t >= cut)) });
  }
  const ok = all.filter(r => r.train.n >= 40).sort((a, b) => b.train.totalR - a.train.totalR);
  if (!ok.length) { families.push({ id: F.id, name: F.name, desc: F.desc, combos: F.grid.length, best: null }); log(F.name, 'мало сделок'); continue; }
  const best = ok[0], robust = ok.slice(0, 5).map(r => r.test.totalR);
  const perSym = Object.fromEntries(best.per.map(x => [x.sym.replace('USDT', ''), { train: stats(x.tr.filter(t => t.t < cut)), test: stats(x.tr.filter(t => t.t >= cut)) }]));
  const symsPos = Object.values(perSym).filter(v => v.test.totalR > 0).length;
  const pass = best.test.n >= 30 && best.test.totalR > 0 && best.test.pf >= 1.2 && robust.filter(v => v > 0).length >= 3 && symsPos >= Math.ceil(data.length / 2);
  const trades = best.per.flatMap(x => x.tr.map(t => ({ ...t, sym: x.sym.replace('USDT', '') })));
  let cum = 0; const eq = [...trades].sort((a, b) => a.x - b.x).map(t => [Math.floor(t.x / 1000), Math.round((cum += t.R) * 100) / 100]);
  const fam = { id: F.id, name: F.name, desc: F.desc, usesOI: F.usesOI, combos: F.grid.length, params: best.p, rules: F.rules(best.p),
    train: best.train, test: best.test, perSym, symsPos, robustTop5Test: robust, pass, equity: eq, last: [...trades].sort((a, b) => a.t - b.t).slice(-40) };
  families.push(fam);
  log(F.name, JSON.stringify(best.p), 'обучение', JSON.stringify(best.train), 'проверка', JSON.stringify(best.test), 'топ5', robust.join(' '), 'монет в плюсе', symsPos, pass ? 'ПРОШЛА' : 'не прошла');
  const score = best.test.pf;
  if (pass && (!chosen || score > chosen.score)) chosen = { score, fam, trades };
}
// если ничего не прошло — показываем лучшую по проверке как кандидата (с пометкой)
if (!chosen) {
  const cand = families.filter(f => f.test).sort((a, b) => b.test.totalR - a.test.totalR)[0];
  if (cand) { const F = FAMILIES.find(x => x.id === cand.id); const per = data.map(d => ({ sym: d.sym, tr: simulate(d.bars, F.sig(cand.params)) }));
    chosen = { fam: cand, trades: per.flatMap(x => x.tr.map(t => ({ ...t, sym: x.sym.replace('USDT', '') }))) }; }
}
const signals = {};
if (chosen) for (const t of chosen.trades) (signals[t.sym] ||= []).push({ t: Math.floor(t.t / 1000), x: Math.floor(t.x / 1000), d: t.dir, e: t.e, sl: t.sl, tp: t.tp, xp: t.xp, R: t.R, w: t.why });
for (const k in signals) signals[k].sort((a, b) => a.t - b.t);

const res = { tf: '4h', generated: Math.floor(Date.now() / 1000), from: Math.floor(t0 / 1000), to: Math.floor(t1 / 1000), cut: Math.floor(cut / 1000),
  syms: data.map(d => d.sym), costPct: COST * 100, years: YEARS, families,
  strategy: chosen ? { id: chosen.fam.id, name: chosen.fam.name, pass: chosen.fam.pass, rules: chosen.fam.rules, params: chosen.fam.params, test: chosen.fam.test, train: chosen.fam.train, usesOI: chosen.fam.usesOI } : null,
  signals };
fs.mkdirSync(OUT, { recursive: true });
fs.writeFileSync(`${OUT}/results4h.json`, JSON.stringify(res));
log('готово', (fs.statSync(`${OUT}/results4h.json`).size / 1024).toFixed(0), 'КБ; стратегия:', res.strategy && res.strategy.name, res.strategy && res.strategy.pass ? '(прошла)' : '(кандидат)');

const token = process.env.GH_TOKEN, repo = process.env.GITHUB_REPOSITORY;
if (token && repo) {
  const sh = c => execSync(c, { cwd: OUT, stdio: 'pipe' });
  fs.rmSync(`${OUT}/.git`, { recursive: true, force: true });
  sh('git init -q -b backtest4h'); sh('git add -A');
  sh(`git -c user.name=backtest -c user.email=41898282+github-actions[bot]@users.noreply.github.com commit -q -m "backtest4h ${new Date().toISOString()}"`);
  sh(`git push -qf "https://x-access-token:${token}@github.com/${repo}.git" backtest4h`);
  log('опубликовано в ветку backtest4h');
}
