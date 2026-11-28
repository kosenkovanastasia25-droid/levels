// Бэктест сетапов «уровни + ликвидации» на истории Binance USDT-M фьючерсов.
// Данные: data.binance.vision — 5m свечи, bookDepth (глубина стакана ±1..5 %), metrics (открытый интерес).
// Ликвидации в архиве USDT-M закончились 31.03.2024, поэтому волна ликвидаций = резкое падение открытого интереса на большой свече.
// Запускается GitHub Actions, пишет results.json в ветку `backtest`.
import fs from 'node:fs';
import { execSync } from 'node:child_process';

const SYMS = (process.env.SYMS || 'BTCUSDT,ETHUSDT,SOLUSDT').split(',');
const DAYS = +(process.env.DAYS || 180);
const COST = +(process.env.COST_PCT || 0.12) / 100;   // комиссия taker 0.05 % ×2 + проскальзывание
const TRAIN = 0.7;
const BASE = 'https://data.binance.vision/data/futures/um/daily';
const TMP = '/tmp/bt';
const OUT = process.env.OUT_DIR || 'out';
const B = 300000; // 5 минут
fs.mkdirSync(TMP, { recursive: true });
const sleep = ms => new Promise(r => setTimeout(r, ms));
const log = (...a) => console.log(new Date().toISOString().slice(11, 19), ...a);

const days = [];
for (let i = DAYS; i >= 1; i--) days.push(new Date(Date.now() - i * 86400e3).toISOString().slice(0, 10));

async function getCsv(url) {
  const f = `${TMP}/${url.split('/').pop()}`;
  if (!fs.existsSync(f)) {
    for (let k = 0; k < 3; k++) {
      try {
        const r = await fetch(url);
        if (r.status === 404) return null;
        if (!r.ok) throw new Error('HTTP ' + r.status);
        fs.writeFileSync(f, Buffer.from(await r.arrayBuffer()));
        break;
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

// ---------- загрузка ----------
async function load(sym) {
  const kl = await pool(days, 8, d => getCsv(`${BASE}/klines/${sym}/5m/${sym}-5m-${d}.zip`));
  const bd = await pool(days, 8, d => getCsv(`${BASE}/bookDepth/${sym}/${sym}-bookDepth-${d}.zip`));
  const mt = await pool(days, 8, d => getCsv(`${BASE}/metrics/${sym}/${sym}-metrics-${d}.zip`));
  const bars = new Map();
  for (const t of kl) for (const r of rows(t)) {
    const t0 = ts(r[0]); if (!isFinite(t0)) continue;
    bars.set(t0, { t: t0, o: +r[1], h: +r[2], l: +r[3], c: +r[4], v: +r[5] });
  }
  // bookDepth: timestamp, percentage, depth, notional → последний снимок внутри каждой 5m свечи
  const snaps = new Map(); const pcts = new Set(); let sample = null;
  for (const t of bd) for (const r of rows(t)) {
    const t0 = ts(r[0]), p = +r[1], n = +r[3]; if (!isFinite(t0) || !isFinite(p)) continue;
    if (!sample) sample = r.join(',');
    pcts.add(p);
    const k = Math.floor(t0 / B) * B; let s = snaps.get(k);
    if (!s || t0 > s.t) { s = { t: t0, m: {} }; snaps.set(k, s); }
    if (t0 === s.t) s.m[p] = n;
  }
  // metrics: create_time (конец 5m окна), ..., sum_open_interest_value (кол. 3), ..., taker ratio (последняя)
  const oi = new Map(), tk = new Map();
  for (const t of mt) for (const r of rows(t)) {
    const t0 = ts(r[0]); if (!isFinite(t0)) continue;
    const k = Math.floor(t0 / B) * B - B; oi.set(k, +r[3]); tk.set(k, +r[r.length - 1]);
  }
  const arr = [...bars.values()].sort((a, b) => a.t - b.t);
  // накопительная ли глубина: notional(−5) заметно больше notional(−1)?
  let cumVotes = 0, tot = 0;
  for (const s of snaps.values()) { if (s.m[-5] && s.m[-1]) { tot++; if (s.m[-5] > s.m[-1] * 1.3) cumVotes++; } }
  const cumulative = tot ? cumVotes / tot > 0.5 : true;
  const side = (m, pc, sign) => {
    if (cumulative) { const keys = Object.keys(m).map(Number).filter(x => Math.sign(x) === sign && Math.abs(x) <= pc + 1e-9); if (!keys.length) return NaN; const kmax = keys.reduce((a, b) => Math.abs(b) > Math.abs(a) ? b : a); return m[kmax]; }
    let s = 0, any = false; for (const [k, v] of Object.entries(m)) { const x = +k; if (Math.sign(x) === sign && Math.abs(x) <= pc + 1e-9) { s += v; any = true; } } return any ? s : NaN;
  };
  for (const b of arr) {
    const s = snaps.get(b.t);
    for (const pc of [1, 2, 5]) {
      let v = NaN;
      if (s) { const bi = side(s.m, pc, -1), as = side(s.m, pc, 1); if (bi + as > 0) v = (bi - as) / (bi + as) * 100; }
      b['i' + pc] = v;
    }
    b.oi = oi.get(b.t); b.tk = tk.get(b.t);
  }
  log(sym, `свечей ${arr.length}, снимков стакана ${snaps.size}, OI ${oi.size}; уровни глубины: ${[...pcts].sort((a, b) => a - b).join(' ')}; накопительная=${cumulative}; пример: ${sample}`);
  return { sym, bars: arr, info: { bars: arr.length, depthSnaps: snaps.size, oiPoints: oi.size, pcts: [...pcts].sort((a, b) => a - b), cumulative } };
}

// ---------- признаки ----------
function features(bars) {
  const n = bars.length;
  for (let i = 0; i < n; i++) {
    const b = bars[i], p = bars[i - 1];
    b.tr = p ? Math.max(b.h - b.l, Math.abs(b.h - p.c), Math.abs(b.l - p.c)) : b.h - b.l;
    let s = 0, c = 0; for (let j = Math.max(0, i - 13); j <= i; j++) { s += bars[j].tr; c++; } b.atr = s / c;
    b.doi = p && p.oi && b.oi ? (b.oi / p.oi - 1) * 100 : NaN;
  }
  // z-score перекоса за сутки (288 свечей)
  for (const k of ['i1', 'i5']) {
    for (let i = 0; i < n; i++) {
      let s = 0, s2 = 0, c = 0;
      for (let j = Math.max(0, i - 288); j < i; j++) { const v = bars[j][k]; if (isFinite(v)) { s += v; s2 += v * v; c++; } }
      const v = bars[i][k];
      if (c > 100 && isFinite(v)) { const m = s / c, sd = Math.sqrt(Math.max(s2 / c - m * m, 1e-9)); bars[i]['z' + k] = (v - m) / sd; } else bars[i]['z' + k] = NaN;
    }
  }
}

// ---------- симуляция ----------
function simulate(bars, sig) {
  const trades = []; let busyUntil = -1;
  for (let i = 30; i < bars.length - 1; i++) {
    if (i <= busyUntil) continue;
    const s = sig(bars, i); if (!s) continue;
    const e = bars[i + 1].o, dir = s.dir;
    let stop = s.stop; const minRisk = 0.25 * bars[i].atr;
    if (dir * (e - stop) < minRisk) stop = e - dir * minRisk;
    const risk = dir * (e - stop); if (!(risk > 0)) continue;
    const target = e + dir * s.tp * risk;
    let exit = null, j = i + 1, why = 'время';
    for (; j < bars.length && j <= i + s.maxH; j++) {
      const b = bars[j];
      if (dir > 0 ? b.l <= stop : b.h >= stop) { exit = stop; why = 'стоп'; break; }
      if (dir > 0 ? b.h >= target : b.l <= target) { exit = target; why = 'цель'; break; }
    }
    if (exit == null) { j = Math.min(j, bars.length - 1); exit = bars[j].c; }
    const R = dir * (exit - e) / risk - COST * e / risk;
    trades.push({ t: bars[i + 1].t, x: bars[j].t, dir, e: +e.toPrecision(7), R: Math.round(R * 100) / 100, why });
    busyUntil = j;
  }
  return trades;
}
function stats(tr) {
  const n = tr.length; if (!n) return { n: 0, win: 0, avgR: 0, totalR: 0, pf: 0, maxDD: 0 };
  let w = 0, pos = 0, neg = 0, cum = 0, peak = 0, dd = 0;
  for (const t of tr) { if (t.R > 0) { w++; pos += t.R; } else neg -= t.R; cum += t.R; peak = Math.max(peak, cum); dd = Math.max(dd, peak - cum); }
  const r2 = v => Math.round(v * 100) / 100;
  return { n, win: r2(w / n * 100), avgR: r2(cum / n), totalR: r2(cum), pf: r2(neg ? pos / neg : pos ? 99 : 0), maxDD: r2(dd) };
}

// ---------- семейства сетапов ----------
const grid = o => Object.entries(o).reduce((acc, [k, vs]) => acc.flatMap(a => vs.map(v => ({ ...a, [k]: v }))), [{}]);
const lowest = (bars, i, L) => { let m = Infinity; for (let j = i - L; j < i; j++) m = Math.min(m, bars[j].l); return m; };
const highest = (bars, i, L) => { let m = -Infinity; for (let j = i - L; j < i; j++) m = Math.max(m, bars[j].h); return m; };

const FAMILIES = [
  {
    id: 'sweep', name: 'Снятие ликвидаций и возврат',
    desc: 'Цена прокалывает экстремум последних L свечей большой свечой, открытый интерес резко падает (выбило позиции), свеча закрывается обратно. Вход против прокола, стоп за тенью.',
    grid: grid({ k: [1.5, 2, 3], x: [0.2, 0.5, 1], L: [12, 48], tp: [1.5, 2, 3], f: [0, 1] }),
    sig: p => (bs, i) => {
      const b = bs[i], rng = b.h - b.l; if (!(rng >= p.k * bs[i - 1].atr) || !(b.doi <= -p.x)) return null;
      if (b.l < lowest(bs, i, p.L) && (b.c - b.l) / rng >= 0.55 && (!p.f || b.i1 > 0)) return { dir: 1, stop: b.l - 0.1 * b.atr, tp: p.tp, maxH: 48 };
      if (b.h > highest(bs, i, p.L) && (b.h - b.c) / rng >= 0.55 && (!p.f || b.i1 < 0)) return { dir: -1, stop: b.h + 0.1 * b.atr, tp: p.tp, maxH: 48 };
      return null;
    },
    rules: p => [
      `Свеча 5м шире ${p.k}× среднего диапазона (ATR14) и пробивает минимум/максимум последних ${p.L} свечей (${p.L * 5 / 60} ч).`,
      `Открытый интерес за эту свечу упал минимум на ${p.x} % — признак волны ликвидаций.`,
      `Свеча закрылась обратно: хвост прокола не меньше 55 % её длины.`,
      p.f ? 'Перекос стакана ±1 % на стороне сделки (для лонга — плюс, для шорта — минус).' : 'Фильтр перекоса стакана не нужен.',
      `Вход на открытии следующей свечи против прокола, стоп за тенью (+0,1 ATR), цель ${p.tp}R, максимум 4 часа в сделке.`,
    ],
  },
  {
    id: 'cascade', name: 'Каскад ликвидаций — продолжение',
    desc: 'Большая свеча с резким падением открытого интереса закрывается у экстремума — принудительные закрытия толкают цену дальше. Вход по направлению свечи.',
    grid: grid({ k: [1.5, 2, 3], x: [0.2, 0.5, 1], m: [1, 1.5], tp: [1.5, 2, 3] }),
    sig: p => (bs, i) => {
      const b = bs[i], rng = b.h - b.l; if (!(rng >= p.k * bs[i - 1].atr) || !(b.doi <= -p.x)) return null;
      if ((b.h - b.c) / rng <= 0.25 && b.c > b.o) return { dir: 1, stop: b.c - p.m * b.atr, tp: p.tp, maxH: 24 };
      if ((b.c - b.l) / rng <= 0.25 && b.c < b.o) return { dir: -1, stop: b.c + p.m * b.atr, tp: p.tp, maxH: 24 };
      return null;
    },
    rules: p => [
      `Свеча 5м шире ${p.k}× ATR14, открытый интерес за неё упал минимум на ${p.x} %.`,
      'Свеча закрылась в крайней четверти своего диапазона по направлению движения.',
      `Вход по направлению свечи, стоп ${p.m}× ATR от входа, цель ${p.tp}R, максимум 2 часа.`,
    ],
  },
  {
    id: 'book', name: 'Перекос стакана',
    desc: 'Перекос стакана резко отклоняется от своего суточного среднего (z-оценка). Проверяются оба варианта: идти за стаканом или против него.',
    grid: grid({ d: [1, 5], z: [1.5, 2, 2.5], mode: ['trend', 'contra'], m: [1.5, 3], tp: [1.5, 2] }),
    sig: p => (bs, i) => {
      const z = bs[i]['zi' + p.d], z0 = bs[i - 1]['zi' + p.d]; if (!isFinite(z) || !isFinite(z0)) return null;
      let dir = 0; if (z >= p.z && z0 < p.z) dir = 1; else if (z <= -p.z && z0 > -p.z) dir = -1; if (!dir) return null;
      if (p.mode === 'contra') dir = -dir;
      return { dir, stop: bs[i].c - dir * p.m * bs[i].atr, tp: p.tp, maxH: 48 };
    },
    rules: p => [
      `Перекос стакана ±${p.d} % пересекает уровень ${p.z} стандартных отклонений от своего среднего за сутки.`,
      p.mode === 'trend' ? 'Вход в сторону перекоса: больше заявок на покупку — лонг.' : 'Вход против перекоса: больше заявок на покупку — шорт (стена как приманка).',
      `Стоп ${p.m}× ATR, цель ${p.tp}R, максимум 4 часа.`,
    ],
  },
  {
    id: 'diverg', name: 'Расхождение цены и стакана',
    desc: 'Цена обновляет экстремум за L свечей, а перекос стакана ±2 % за то же время ушёл в обратную сторону. Вход против движения цены.',
    grid: grid({ L: [24, 72], d: [10, 20], m: [1.5, 2.5], tp: [1.5, 2] }),
    sig: p => (bs, i) => {
      const b = bs[i], a = bs[i - p.L]; if (!a || !isFinite(b.i2) || !isFinite(a.i2)) return null;
      if (b.h > highest(bs, i, p.L) && b.i2 <= a.i2 - p.d) return { dir: -1, stop: b.c + p.m * b.atr, tp: p.tp, maxH: 48 };
      if (b.l < lowest(bs, i, p.L) && b.i2 >= a.i2 + p.d) return { dir: 1, stop: b.c - p.m * b.atr, tp: p.tp, maxH: 48 };
      return null;
    },
    rules: p => [
      `Цена обновляет максимум (минимум) последних ${p.L} свечей (${p.L * 5 / 60} ч).`,
      `Перекос стакана ±2 % за это время снизился (вырос) минимум на ${p.d} пунктов.`,
      `Вход против движения цены, стоп ${p.m}× ATR, цель ${p.tp}R, максимум 4 часа.`,
    ],
  },
];

// ---------- прогон ----------
const data = [];
for (const s of SYMS) { const d = await load(s); if (d.bars.length < 2000) { log(s, 'мало данных, пропуск'); continue; } features(d.bars); data.push(d); }
if (!data.length) { log('нет данных'); process.exit(1); }
const t0 = Math.min(...data.map(d => d.bars[0].t)), t1 = Math.max(...data.map(d => d.bars.at(-1).t));
const cut = t0 + (t1 - t0) * TRAIN;

const families = [];
for (const F of FAMILIES) {
  let best = null; const all = [];
  for (const p of F.grid) {
    const per = data.map(d => ({ sym: d.sym, tr: simulate(d.bars, F.sig(p)) }));
    const trAll = per.flatMap(x => x.tr);
    const train = stats(trAll.filter(t => t.t < cut).sort((a, b) => a.t - b.t));
    const test = stats(trAll.filter(t => t.t >= cut).sort((a, b) => a.t - b.t));
    const row = { p, train, test, per };
    all.push(row);
    if (train.n >= 30 && (!best || train.totalR > best.train.totalR)) best = row;
  }
  // устойчивость: как ведут себя на проверке 5 лучших по обучению наборов
  const top5 = all.filter(r => r.train.n >= 30).sort((a, b) => b.train.totalR - a.train.totalR).slice(0, 5);
  const robust = top5.map(r => r.test.totalR);
  if (!best) { families.push({ id: F.id, name: F.name, desc: F.desc, combos: F.grid.length, best: null }); log(F.name, 'нет набора с ≥30 сделками на обучении'); continue; }
  const trades = best.per.flatMap(x => x.tr.map(t => ({ ...t, sym: x.sym.replace('USDT', '') }))).sort((a, b) => a.t - b.t);
  let cum = 0; const eq = trades.map(t => [Math.floor(t.x / 1000), Math.round((cum += t.R) * 100) / 100]);
  const step = Math.max(1, Math.ceil(eq.length / 1500));
  const perSym = Object.fromEntries(best.per.map(x => [x.sym.replace('USDT', ''), { train: stats(x.tr.filter(t => t.t < cut)), test: stats(x.tr.filter(t => t.t >= cut)) }]));
  const pass = best.test.n >= 20 && best.test.totalR > 0 && best.test.pf >= 1.1 && robust.filter(v => v > 0).length >= 3;
  families.push({
    id: F.id, name: F.name, desc: F.desc, combos: F.grid.length, params: best.p, rules: F.rules(best.p),
    train: best.train, test: best.test, perSym, robustTop5Test: robust, pass,
    equity: eq.filter((_, i) => i % step === 0 || i === eq.length - 1), last: trades.slice(-40),
  });
  log(F.name, JSON.stringify(best.p), 'обучение', JSON.stringify(best.train), 'проверка', JSON.stringify(best.test), 'топ5 на проверке', robust.join(' '), pass ? 'ПРОШЛА' : 'не прошла');
}

const res = {
  generated: Math.floor(Date.now() / 1000), from: Math.floor(t0 / 1000), to: Math.floor(t1 / 1000), cut: Math.floor(cut / 1000),
  syms: data.map(d => d.sym), costPct: COST * 100, days: DAYS, dataInfo: Object.fromEntries(data.map(d => [d.sym, d.info])), families,
};
fs.mkdirSync(OUT, { recursive: true });
fs.writeFileSync(`${OUT}/results.json`, JSON.stringify(res));
log('готово:', `${OUT}/results.json`, (fs.statSync(`${OUT}/results.json`).size / 1024).toFixed(0), 'КБ');

const token = process.env.GH_TOKEN, repo = process.env.GITHUB_REPOSITORY;
if (token && repo) {
  const sh = c => execSync(c, { cwd: OUT, stdio: 'pipe' });
  fs.rmSync(`${OUT}/.git`, { recursive: true, force: true });
  sh('git init -q -b backtest'); sh('git add -A');
  sh(`git -c user.name=backtest -c user.email=41898282+github-actions[bot]@users.noreply.github.com commit -q -m "backtest ${new Date().toISOString()}"`);
  sh(`git push -qf "https://x-access-token:${token}@github.com/${repo}.git" backtest`);
  log('опубликовано в ветку backtest');
}
