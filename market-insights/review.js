/**
 * market-insights/review.js
 *
 * Two one-page reports built on getReport (query.js), both like Domus's own:
 *   /review        Market Review: eight numbers, each with change vs last year, a 13-period sparkline
 *                  and change vs the period before. Printable, and shareable with clients through
 *                  /share/review (public, numbers fetched on the server, optional agent branding).
 *   /infographic   Market Infographic: six numbers on a coastal card for social media, in four sizes,
 *                  downloaded as PNG or printed to PDF, with the member's branding.
 * Both pages share one set of controls: area, home types, period type and period.
 */

import { CLIENT_LIB, ICONS, METRIC_ICONS, scriptJson, icon, esc, BASE_CSS, THEME_BOOT } from './client.js';
import { renderShell } from './shell.js';
import { DRILL_HTML, DRILL_CSS, DRILL_JS } from './drill.js';
import { REPORT_METRICS } from './query.js';
import { SOURCE_NOTE } from './metrics-meta.js';

const REVIEW_LABELS = {
    median_sold_price: 'Median sale price', units_sold: 'Closed sales', median_days_to_contract: 'Median days on market',
    avg_sale_to_list: 'List price received', median_sold_ppsf: 'Median sold $/sq ft', new_listings: 'New listings',
    active_inventory: 'Active inventory', months_supply: 'Months supply of inventory',
};
const REVIEW_ICONS = { ...METRIC_ICONS, median_sold_ppsf: 'tag', median_sold_price: 'cash' };
const GOOD = {  // which direction reads as good news for a seller's market report; null = neutral
    median_sold_price: 'up', units_sold: 'up', median_days_to_contract: 'down', avg_sale_to_list: 'up',
    median_sold_ppsf: 'up', new_listings: null, active_inventory: null, months_supply: null,
};
const FORMATS = {
    median_sold_price: 'usd', units_sold: 'int', median_days_to_contract: 'int', avg_sale_to_list: 'pct1',
    median_sold_ppsf: 'usd', new_listings: 'int', active_inventory: 'int', months_supply: 'dec1',
};

/* ---------------- shared controls ---------------- */

const CONTROLS_HTML = `
<section class="card rp-ctl no-print" aria-label="Report settings">
  <label class="f"><span>Area</span><select id="r-area"></select></label>
  <div class="f"><span>Home type</span><div class="chips" id="r-type" role="group" aria-label="Home type"></div></div>
  <div class="f"><span>Period type</span><div class="seg" id="r-grain" role="radiogroup" aria-label="Period type"></div></div>
  <label class="f"><span>Period</span><select id="r-period"></select></label>
</section>`;

const CONTROLS_CSS = `
.rp { max-width: 1180px; margin: 0 auto; padding: 22px 22px 60px; }
.rp-ctl { display: flex; flex-wrap: wrap; gap: 14px 20px; align-items: flex-end; margin-bottom: 18px; padding: 16px 18px; }
.f { display: grid; gap: 6px; min-width: 0; }
.f > span { font-size: 12.5px; font-weight: 700; color: var(--mi-muted); }
.chips { display: flex; flex-wrap: wrap; gap: 6px; }
.chips .chip { padding: 6px 11px; font-size: 12.5px; }
.chip[aria-checked="true"] { background: var(--mi-accent-weak); color: var(--mi-accent); border-color: var(--mi-accent); }
.seg { display: inline-flex; flex-wrap: wrap; background: var(--mi-surface-2); border: 1px solid var(--mi-line); border-radius: 10px; padding: 3px; gap: 2px; }
.seg button { border: 0; background: none; font: inherit; font-size: 13px; font-weight: 600; color: var(--mi-muted); padding: 6px 10px; border-radius: 7px; cursor: pointer; white-space: nowrap; }
.seg button[aria-checked="true"] { background: var(--mi-surface); color: var(--mi-text); box-shadow: var(--mi-shadow); }
.rp-top { display: flex; justify-content: space-between; align-items: flex-end; gap: 12px; flex-wrap: wrap; margin-bottom: 14px; }
.rp-top h1 { margin: 0; font-size: 26px; letter-spacing: -.02em; }
.rp-top p { margin: 4px 0 0; color: var(--mi-muted); font-size: 14px; }
.rp-act { display: flex; gap: 8px; flex-wrap: wrap; }
.tog { display: flex; gap: 8px; align-items: center; font-size: 13.5px; font-weight: 600; cursor: pointer; }
@media (max-width: 640px) { .rp { padding: 14px 12px 40px; } }
@media print { .no-print { display: none !important; } .rp { padding: 0; max-width: none; } }`;

/* Browser code shared by both pages, kept as text so the bundler leaves it alone. Uses MI, $, state, OPT, load(). */
const CONTROLS_JS = String.raw`
const $ = id => document.getElementById(id);
const GRAINS = { month: 'Monthly', week: 'Weekly', quarter: 'Quarterly', ytd: 'YTD', year: 'Full year' };
const TYPE_KEYS = ['sf', 'condo', 'villa', 'townhouse', 'manufactured'];
const MONTHS = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
const qs = new URLSearchParams(location.search);
const OWN = ['area', 'type', 'grain', 'period', 'size', 'cmp', 'brand', 'theme'];
const state = {
  area: qs.get('area') || 'all',
  type: (qs.get('type') || '').split(',').filter(t => TYPE_KEYS.includes(t)),
  grain: GRAINS[qs.get('grain')] ? qs.get('grain') : 'month',
  period: qs.get('period') || '',
  extra: [...qs].filter(([k]) => !OWN.includes(k)),  // other explorer filters passed in a link
};
let OPT = null;
const pad = n => String(n).padStart(2, '0');
const isoDay = d => d.toISOString().slice(0, 10);
function periodOptions(grain) {
  const latest = OPT.latestComplete, out = [];
  const [ly, lm] = latest.split('-').map(Number);
  if (grain === 'month') for (let i = 0; i < 36; i++) { const m = MI.shiftMonth(latest, -i); out.push([m, MI.monthLabel(m)]); }
  else if (grain === 'quarter') {
    let qm = Math.floor((lm - 1) / 3) * 3 + 1, q = ly + '-' + pad(qm);
    if (MI.shiftMonth(q, 2) > latest) q = MI.shiftMonth(q, -3);
    for (let i = 0; i < 16; i++) { const m = MI.shiftMonth(q, -3 * i); out.push([m, 'Q' + Math.ceil(+m.slice(5) / 3) + ' ' + m.slice(0, 4)]); }
  } else if (grain === 'week') {
    const end = new Date(Date.UTC(ly, lm, 0));
    let d = new Date(end.getTime() - ((end.getUTCDay() + 6) % 7) * 864e5);
    if (d.getTime() + 6 * 864e5 > end.getTime()) d = new Date(d.getTime() - 7 * 864e5);
    for (let i = 0; i < 52; i++) { const s = isoDay(d); out.push([s, 'Week of ' + MONTHS[d.getUTCMonth()] + ' ' + d.getUTCDate() + ', ' + d.getUTCFullYear()]); d = new Date(d.getTime() - 7 * 864e5); }
  } else {
    const last = grain === 'year' && lm !== 12 ? ly - 1 : ly;
    for (let y = last; y >= 2019; y--) out.push([String(y), grain === 'ytd' ? y + ' YTD (Jan–' + MONTHS[lm - 1] + ')' : String(y)]);
  }
  return out;
}
function reportParams(more) {
  const p = new URLSearchParams();
  p.set('grain', state.grain);
  if (state.period) p.set('period', state.period);
  if (state.area !== 'all') { const [k, v] = state.area.split(':'); p.set(k === 'county' ? 'county' : k === 'city' ? 'city' : 'zip', v); }
  if (state.type.length) p.set('type', state.type.join(','));
  for (const [k, v] of state.extra) p.append(k, v);
  for (const k in more || {}) if (more[k] != null) p.set(k, more[k]);
  return p;
}
function pageParams() {
  const p = new URLSearchParams();
  if (state.area !== 'all') p.set('area', state.area);
  if (state.type.length) p.set('type', state.type.join(','));
  if (state.grain !== 'month') p.set('grain', state.grain);
  if (state.period) p.set('period', state.period);
  for (const [k, v] of state.extra) p.append(k, v);
  return p;
}
function areaName() { const a = OPT.areas.find(z => z.key === state.area); return a ? a.label : 'Lee, Collier & Hendry'; }
function renderControls() {
  const sel = $('r-area'); sel.textContent = '';
  const groups = { all: null, county: 'Counties', city: 'Cities', zip: 'ZIP codes' };
  let og = null, kind = null;
  for (const a of OPT.areas) {
    if (a.kind !== kind) { kind = a.kind; og = groups[kind] ? MI.el('optgroup', { label: groups[kind] }) : null; if (og) sel.appendChild(og); }
    (og || sel).appendChild(MI.el('option', { value: a.key }, a.kind === 'all' ? 'All of Lee, Collier & Hendry' : a.label));
  }
  if (!OPT.areas.some(a => a.key === state.area)) state.area = 'all';
  sel.value = state.area;
  sel.onchange = () => { state.area = sel.value; changed(); };
  const tc = $('r-type'); tc.textContent = '';
  const all = MI.el('button', { type: 'button', class: 'chip', role: 'checkbox', 'aria-checked': String(!state.type.length) }, 'All homes');
  all.onclick = () => { state.type = []; renderControls(); changed(); };
  tc.appendChild(all);
  for (const t of TYPE_KEYS) {
    const b = MI.el('button', { type: 'button', class: 'chip', role: 'checkbox', 'aria-checked': String(state.type.includes(t)) }, OPT.types[t]);
    b.onclick = () => { state.type = state.type.includes(t) ? state.type.filter(x => x !== t) : [...state.type, t]; renderControls(); changed(); };
    tc.appendChild(b);
  }
  const g = $('r-grain'); g.textContent = '';
  for (const k in GRAINS) {
    const b = MI.el('button', { type: 'button', role: 'radio', 'aria-checked': String(state.grain === k) }, GRAINS[k]);
    b.onclick = () => { if (state.grain === k) return; state.grain = k; state.period = ''; renderControls(); changed(); };
    g.appendChild(b);
  }
  const ps = $('r-period'); ps.textContent = '';
  const opts = periodOptions(state.grain);
  for (const [v, l] of opts) ps.appendChild(MI.el('option', { value: v }, l));
  if (!opts.some(o => o[0] === state.period)) state.period = opts[0][0];
  ps.value = state.period;
  ps.onchange = () => { state.period = ps.value; changed(); };
}
let reqId = 0;
async function changed() {
  history.replaceState(null, '', location.pathname + (pageParams().toString() ? '?' + pageParams() : ''));
  const id = ++reqId;
  document.body.classList.add('rp-loading');
  try {
    const d = await MI.api('report?' + reportParams().toString());
    if (id === reqId) { REPORT = d; draw(); }
  } catch (e) { if (id === reqId) toast('Could not load: ' + e.message); }
  finally { if (id === reqId) document.body.classList.remove('rp-loading'); }
}
`;

/* ---------------- Market Review ---------------- */

const REVIEW_BODY = `
<div class="rv-head">
  <div><p class="eyebrow">Market Review</p><h1 id="rv-title">Loading…</h1><p class="muted" id="rv-sub"></p></div>
  <div class="rv-brand" id="rv-brand"></div>
</div>
<div class="rv-cols" aria-hidden="true"><span></span><span id="rv-ly-h">vs last year</span><span id="rv-sp-h">Last 13 periods</span><span id="rv-prev-h">vs last period</span><span></span></div>
<div class="rv-rows" id="rv-rows"></div>
<p class="rv-src" id="rv-src"></p>`;

const REVIEW_CSS = `
.rv { padding: 26px 28px 20px; }
.rv-head { display: flex; justify-content: space-between; gap: 18px; align-items: flex-start; border-bottom: 1px solid var(--mi-line); padding-bottom: 16px; margin-bottom: 4px; }
.rv-head h1 { margin: 2px 0 4px; font-size: 30px; letter-spacing: -.02em; }
.rv-head .eyebrow { margin: 0; color: var(--mi-accent); font-weight: 800; font-size: 12.5px; letter-spacing: .06em; text-transform: uppercase; }
.rv-head .muted { margin: 0; color: var(--mi-muted); font-size: 14px; }
.rv-brand { display: flex; gap: 12px; align-items: center; text-align: right; }
.rv-brand img.ph { width: 54px; height: 54px; border-radius: 50%; object-fit: cover; }
.rv-brand img.lg { max-height: 44px; max-width: 140px; object-fit: contain; }
.rv-brand b { display: block; font-size: 15px; } .rv-brand span { display: block; font-size: 12.5px; color: var(--mi-muted); }
.rv-cols, .rv-row { display: grid; grid-template-columns: 52px 112px minmax(120px, 1fr) 112px minmax(190px, 240px); gap: 14px; align-items: center; }
.rv-cols { padding: 10px 0 4px; font-size: 11.5px; font-weight: 700; color: var(--mi-muted); text-transform: uppercase; letter-spacing: .05em; }
.rv-cols span:nth-child(2), .rv-cols span:nth-child(4) { text-align: center; }
.rv-row { padding: 12px 0; border-top: 1px solid var(--mi-line); }
.rv-row:first-child { border-top: 0; }
.rv-ic { width: 44px; height: 44px; border-radius: 12px; background: var(--mi-accent-weak); color: var(--mi-accent); display: grid; place-items: center; }
.rv-ic .ico { width: 23px; height: 23px; }
.rv-d { text-align: center; line-height: 1.15; }
.rv-d b { display: block; font-size: 22px; }
.rv-d span { font-size: 14px; font-weight: 700; }
.rv-d.good { color: var(--mi-good); } .rv-d.bad { color: var(--mi-bad); } .rv-d.neutral { color: var(--mi-muted); }
.rv-sp svg { width: 100%; height: 46px; display: block; overflow: visible; }
.rv-v { text-align: right; }
.rv-v small { display: block; font-size: 13px; font-weight: 700; color: var(--mi-muted); }
.rv-v b { display: block; font-size: 28px; letter-spacing: -.02em; line-height: 1.15; }
.rv-v button { all: unset; cursor: pointer; border-radius: 6px; }
.rv-v button:hover b { color: var(--mi-accent); } .rv-v button:focus-visible { outline: 2px solid var(--mi-accent); outline-offset: 2px; }
.rv-src { margin: 14px 0 0; font-size: 11.5px; color: var(--mi-muted); border-top: 1px solid var(--mi-line); padding-top: 10px; }
.rp-loading .rv-rows { opacity: .45; }
@media (max-width: 720px) {
  .rv { padding: 18px 16px 14px; }
  .rv-head { flex-direction: column; } .rv-brand { text-align: left; }
  .rv-cols { display: none; }
  .rv-row { grid-template-columns: 44px 1fr 1fr; grid-template-areas: "ic v v" "ly sp pv"; gap: 8px 10px; }
  .rv-ic { grid-area: ic; width: 40px; height: 40px; } .rv-v { grid-area: v; text-align: left; }
  .rv-d.ly { grid-area: ly; } .rv-sp { grid-area: sp; } .rv-d.pv { grid-area: pv; }
  .rv-d b { font-size: 17px; display: inline; } .rv-d span { font-size: 13px; } .rv-d small { display: block; font-size: 11px; color: var(--mi-muted); font-weight: 600; }
  .rv-v b { font-size: 24px; }
}
@media (min-width: 721px) { .rv-d small { display: none; } }
@media print { .rv { box-shadow: none; border: 0; padding: 0; } .rv-row { break-inside: avoid; } body { -webkit-print-color-adjust: exact; print-color-adjust: exact; } }`;

const REVIEW_DRAW_JS = String.raw`
const tone = (k, d) => !d || d.dir === 'flat' || !GOOD[k] ? 'neutral' : (d.dir === GOOD[k] ? 'good' : 'bad');
function deltaCell(cls, k, cur, ref, refLabel) {
  const td = MI.el('div', { class: 'rv-d ' + cls });
  const d = MI.delta(cur, ref, FORMATS[k], 'up');
  td.classList.add(tone(k, d));
  if (!d) { td.appendChild(MI.el('b', {}, '—')); td.appendChild(MI.el('small', {}, refLabel ? 'vs ' + refLabel : '')); return td; }
  td.appendChild(MI.el('b', {}, d.dir === 'up' ? '↑' : d.dir === 'down' ? '↓' : '→'));
  td.appendChild(MI.el('span', {}, ' ' + d.text));
  td.appendChild(MI.el('small', {}, 'vs ' + refLabel));
  td.title = 'vs ' + refLabel + ': ' + MI.fmt(ref, FORMATS[k]);
  return td;
}
function spark(values) {
  const NS = 'http://www.w3.org/2000/svg', W = 220, H = 46, P = 4;
  const svg = document.createElementNS(NS, 'svg'); svg.setAttribute('viewBox', '0 0 ' + W + ' ' + H); svg.setAttribute('preserveAspectRatio', 'none'); svg.setAttribute('aria-hidden', 'true');
  const v = values.map(x => x == null ? null : +x), ok = v.filter(x => x != null);
  if (ok.length < 2) return svg;
  const lo = Math.min(...ok), hi = Math.max(...ok), span = hi - lo || 1;
  const X = i => P + i * (W - 2 * P) / (v.length - 1), Y = x => H - P - (x - lo) / span * (H - 2 * P);
  let d = '', pen = false;
  v.forEach((x, i) => { if (x == null) { pen = false; return; } d += (pen ? 'L' : 'M') + X(i).toFixed(1) + ' ' + Y(x).toFixed(1); pen = true; });
  const path = document.createElementNS(NS, 'path'); path.setAttribute('d', d); path.setAttribute('fill', 'none'); path.setAttribute('stroke', 'var(--mi-accent)'); path.setAttribute('stroke-width', '2.2'); path.setAttribute('vector-effect', 'non-scaling-stroke'); path.setAttribute('stroke-linejoin', 'round');
  svg.appendChild(path);
  const li = v.length - 1;
  if (v[li] != null) { const c = document.createElementNS(NS, 'circle'); c.setAttribute('cx', X(li)); c.setAttribute('cy', Y(v[li])); c.setAttribute('r', '3.5'); c.setAttribute('fill', 'var(--mi-accent)'); svg.appendChild(c); }
  return svg;
}
function brandBlock(b) {
  const host = $('rv-brand'); host.textContent = '';
  if (!b || !(b.name || b.logo)) return;
  if (b.photo) host.appendChild(MI.el('img', { class: 'ph', src: b.photo, alt: '' }));
  const t = MI.el('div');
  if (b.name) t.appendChild(MI.el('b', {}, b.name));
  const sub = [b.title, b.brokerage].filter(Boolean).join(' · '); if (sub) t.appendChild(MI.el('span', {}, sub));
  const c = [b.phone, b.email].filter(Boolean).join(' · '); if (c) t.appendChild(MI.el('span', {}, c));
  host.appendChild(t);
  if (b.logo) host.appendChild(MI.el('img', { class: 'lg', src: b.logo, alt: b.brokerage || '' }));
}
function drawReview(d, areaLabel, onValue) {
  const unit = { month: 'months', week: 'weeks', quarter: 'quarters', ytd: 'years', year: 'years' }[d.grain];
  $('rv-title').textContent = areaLabel + ' · ' + d.period.label;
  $('rv-sub').textContent = d.summary.charAt(0).toUpperCase() + d.summary.slice(1);
  $('rv-ly-h').textContent = d.ly ? 'vs ' + d.ly.label : 'vs last year';
  $('rv-prev-h').textContent = d.prev ? 'vs ' + d.prev.label : '';
  $('rv-sp-h').textContent = 'Last ' + d.spark.length + ' ' + unit;
  const host = $('rv-rows'); host.textContent = '';
  for (const k of ORDER) {
    const m = d.metrics[k];
    const row = MI.el('div', { class: 'rv-row' });
    const ic = MI.el('div', { class: 'rv-ic' }); ic.innerHTML = ICON_SVG[k]; row.appendChild(ic);
    row.appendChild(deltaCell('ly', k, m.cur, m.ly, d.ly && d.ly.label));
    const sp = MI.el('div', { class: 'rv-sp' }); sp.appendChild(spark(m.spark)); sp.title = d.spark[0].label + ' – ' + d.period.label; row.appendChild(sp);
    if (d.prev) row.appendChild(deltaCell('pv', k, m.cur, m.prev, d.prev.label)); else row.appendChild(MI.el('div', { class: 'rv-d pv neutral' }));
    const v = MI.el('div', { class: 'rv-v' });
    const inner = onValue ? MI.el('button', { type: 'button', title: 'See the listings behind this number' }) : MI.el('div');
    inner.appendChild(MI.el('small', {}, LABELS[k]));
    inner.appendChild(MI.el('b', {}, MI.fmt(m.cur, FORMATS[k])));
    if (onValue) inner.onclick = () => onValue(k, m.cur);
    v.appendChild(inner); row.appendChild(v);
    host.appendChild(row);
  }
  $('rv-src').textContent = SOURCE;
}
`;

function reviewConsts() {
    return `
const ORDER = ${scriptJson(REPORT_METRICS)};
const LABELS = ${scriptJson(REVIEW_LABELS)};
const FORMATS = ${scriptJson(FORMATS)};
const GOOD = ${scriptJson(GOOD)};
const ICON_SVG = ${scriptJson(Object.fromEntries(REPORT_METRICS.map(k => [k, icon(REVIEW_ICONS[k] || 'chart')])))};
const SOURCE = ${scriptJson(SOURCE_NOTE)};`;
}

function memberBrand(me) {
    if (!me) return null;
    const b = me.brand || {};
    return { name: b.display_name || me.member?.name || null, title: b.title, brokerage: b.brokerage, phone: b.phone, email: b.email, photo: b.photo, logo: b.logo };
}

export function renderReview({ member, me, hubUrl }) {
    const body = `
<main class="rp">
  <div class="rp-top no-print">
    <div><h1>Market Review</h1><p>One page with the eight numbers clients ask about. Print it or send a link.</p></div>
    <div class="rp-act">
      <label class="tog"><input type="checkbox" id="r-brand"><span>Show my branding</span></label>
      <button class="btn ghost" id="r-link" type="button">${icon('link')}Copy client link</button>
      <button class="btn ghost" id="r-explore" type="button">${icon('grid')}Open in Explorer</button>
      <button class="btn" id="r-print" type="button">${icon('print')}Print / PDF</button>
    </div>
  </div>
  ${CONTROLS_HTML}
  <section class="card rv" id="rv" aria-live="polite">${REVIEW_BODY}</section>
  <p class="muted no-print rv-hint">Click any number to see the listings behind it.</p>
</main>
${DRILL_HTML}`;
    const script = `
${CLIENT_LIB}
${DRILL_JS}
const ME = ${scriptJson(me ? { publicId: me.publicId, embedBranding: !!me.export?.embedBranding, brand: memberBrand(me) } : null)};
${reviewConsts()}
let REPORT = null;
${CONTROLS_JS}
${REVIEW_DRAW_JS}
const brandOn = () => $('r-brand').checked;
$('r-brand').checked = qs.get('brand') !== '0' && !!(ME && ME.brand && ME.brand.name);
$('r-brand').onchange = () => draw();
function draw() {
  if (!REPORT) return;
  drawReview(REPORT, areaName(), (k, v) => MI.drill.open({ q: reportParams({ metric: k, a: REPORT.period.a, b: REPORT.period.b, grain: null, period: null }), metric: { label: LABELS[k], format: FORMATS[k] }, value: v, period: REPORT.period.label, group: '' }));
  brandBlock(brandOn() && ME ? ME.brand : null);
}
$('r-print').onclick = () => window.print();
$('r-explore').onclick = () => { const p = reportParams(); p.delete('period'); p.set('view', 'trend'); p.set('metric', 'median_sold_price'); location.href = '/explore?' + p; };
$('r-link').onclick = async () => {
  const p = pageParams();
  if (brandOn() && ME && ME.embedBranding) p.set('agent', ME.publicId);
  const url = location.origin + '/share/review?' + p;
  try { await navigator.clipboard.writeText(url); toast(brandOn() && ME && !ME.embedBranding ? 'Link copied. Turn on branding for shared pages in My branding to add yours.' : 'Client link copied'); }
  catch (e) { prompt('Copy this link', url); }
};
(async () => {
  try { OPT = await MI.api('options'); } catch (e) { $('rv-title').textContent = 'Could not load: ' + e.message; return; }
  renderControls(); changed();
})();`;
    return renderShell({ title: 'Market Review · Market Insights', active: 'review', member, hubUrl, body, script, css: CONTROLS_CSS + REVIEW_CSS + DRILL_CSS + '.rv-hint{font-size:12.5px;margin:10px 2px 0}' });
}

/** Public, read-only Market Review for clients. `data` comes from getReport on the server. */
export function renderReviewShare({ data, areaLabel, brand, theme }) {
    const dark = theme === 'dark';
    const accent = brand?.secondary || brand?.primary || null;
    const site = brand?.website ? esc(brand.website) : '';
    return `<!doctype html>
<html lang="en"${dark ? ' data-theme="dark"' : ''}><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>${esc(data ? `${areaLabel} · ${data.period.label} Market Review` : 'Market Review')}</title>
<meta name="robots" content="noindex">
<style>${BASE_CSS}${CONTROLS_CSS}${REVIEW_CSS}${accent ? `:root{--mi-accent:${accent};}` : ''}
body{background:var(--mi-bg)} .sh-f{display:flex;justify-content:space-between;gap:12px;flex-wrap:wrap;font-size:12.5px;color:var(--mi-muted);margin:12px 4px 0}
.sh-f a{color:var(--mi-accent)} .sh-p{margin-left:auto}</style></head>
<body><main class="rp">
${data ? `<section class="card rv">${REVIEW_BODY}</section>
<div class="sh-f no-print"><span>Market Insights · Coconut Coast Organization of REALTORS®${site ? ` · <a href="${site}" rel="noopener">${esc(site.replace(/^https:\/\//, '').replace(/\/$/, ''))}</a>` : ''}</span><button class="btn ghost sh-p" type="button" onclick="window.print()">${icon('print')}Print</button></div>`
        : '<section class="card"><h1>Market Review</h1><p>This report could not be loaded. Please try again later.</p></section>'}
</main>
${data ? `<script>
${CLIENT_LIB}
${reviewConsts()}
const $ = id => document.getElementById(id);
${REVIEW_DRAW_JS}
drawReview(${scriptJson(data)}, ${scriptJson(areaLabel)}, null);
brandBlock(${scriptJson(brand ? { name: brand.name, title: brand.title, brokerage: brand.brokerage, phone: brand.phone, email: brand.email, photo: brand.photo, logo: brand.logo } : null)});
</script>` : ''}
</body></html>`;
}

/* ---------------- Market Infographic ---------------- */

const INFO_METRICS = ['median_sold_price', 'units_sold', 'active_inventory', 'median_days_to_contract', 'median_sold_ppsf', 'new_listings'];

export function renderInfographic({ member, me, hubUrl }) {
    const body = `
<main class="rp">
  <div class="rp-top no-print">
    <div><h1>Market Infographic</h1><p>Six numbers on one card, sized for social media. Your branding comes from <a href="/branding">My branding</a>.</p></div>
    <div class="rp-act">
      <button class="btn ghost" id="x-caption" type="button">${icon('share')}Copy caption</button>
      <button class="btn ghost" id="x-pdf" type="button">${icon('print')}Print / PDF</button>
      <button class="btn" id="x-png" type="button">${icon('download')}Download PNG</button>
    </div>
  </div>
  ${CONTROLS_HTML}
  <section class="card rp-ctl no-print ig-ctl" aria-label="Card settings">
    <div class="f"><span>Size</span><div class="seg" id="i-size" role="radiogroup" aria-label="Size"></div></div>
    <div class="f"><span>Compare with</span><div class="seg" id="i-cmp" role="radiogroup" aria-label="Compare with"></div></div>
    <div class="f"><span>Look</span><div class="seg" id="i-theme" role="radiogroup" aria-label="Look"></div></div>
    <label class="tog"><input type="checkbox" id="i-brand"><span>Show my branding</span></label>
  </section>
  <section class="ig-stage" id="ig-stage" aria-label="Infographic preview"><div class="ig-paper" id="ig-paper"></div></section>
  <div id="print-area" class="print-only" aria-hidden="true"></div>
</main>`;
    const script = `
${CLIENT_LIB}
const ME = ${scriptJson(me ? { brand: memberBrand(me), primary: me.brand?.primary_color || null, accent: me.brand?.accent_color || null } : null)};
const METRICS6 = ${scriptJson(INFO_METRICS)};
const LABELS = ${scriptJson({ ...REVIEW_LABELS, median_days_to_contract: 'Median days on market', median_sold_ppsf: 'Median sold $/sq ft' })};
const FORMATS = ${scriptJson(FORMATS)};
const GOOD = ${scriptJson(GOOD)};
const ICON_PATHS = ${scriptJson(Object.fromEntries(INFO_METRICS.map(k => [k, ICONS[REVIEW_ICONS[k] || 'chart']])))};
const SOURCE = ${scriptJson('Source: SWFLAMLS data via the Coconut Coast Organization of REALTORS®. Deemed reliable but not guaranteed.')};
let REPORT = null;
${CONTROLS_JS}
${INFO_JS}
(async () => {
  try { OPT = await MI.api('options'); } catch (e) { toast('Could not load: ' + e.message); return; }
  renderControls(); renderCardControls(); changed();
})();`;
    return renderShell({ title: 'Market Infographic · Market Insights', active: 'infographic', member, hubUrl, body, script, css: CONTROLS_CSS + INFO_CSS });
}

const INFO_CSS = `
.ig-ctl { margin-top: -6px; }
.ig-stage { background: var(--mi-surface-2); border: 1px solid var(--mi-line); border-radius: var(--mi-radius); padding: 22px; display: grid; place-items: center; min-height: 360px; }
.ig-paper { width: 100%; max-width: 760px; box-shadow: var(--mi-shadow-lg); border-radius: 6px; overflow: hidden; line-height: 0; }
.ig-paper svg { width: 100%; height: auto; display: block; }
.ig-paper.tall { max-width: 420px; } .ig-paper.letter { max-width: 600px; }
.rp-loading .ig-paper { opacity: .5; }
.print-only { display: none; }
@media print {
  @page { size: letter; margin: 0; }
  body * { visibility: hidden; } .print-only, .print-only * { visibility: visible; }
  .print-only { display: block; position: fixed; inset: 0; } .print-only svg { width: 8.5in; height: 11in; }
}
@media (max-width: 640px) { .ig-stage { padding: 10px; } }`;

/* Card drawing (SVG text), kept as text for the same reason as CONTROLS_JS. */
const INFO_JS = String.raw`
const SIZES = {
  square: { w: 1080, h: 1080, scale: 1, name: 'Instagram post', file: 'square' },
  story: { w: 1080, h: 1920, scale: 1, name: 'Story', file: 'story' },
  landscape: { w: 1200, h: 628, scale: 1, name: 'Social post', file: 'social' },
  letter: { w: 850, h: 1100, scale: 3, name: 'Letter', file: 'letter' },
};
const CMPS = { prev: 'Previous period', ly: 'Same period last year' };
const THEMES = { coast: 'Coastal', light: 'Light', brand: 'My colors' };
const card = {
  size: SIZES[qs.get('size')] ? qs.get('size') : 'square',
  cmp: CMPS[qs.get('cmp')] ? qs.get('cmp') : 'prev',
  theme: THEMES[qs.get('theme')] ? qs.get('theme') : 'coast',
  brand: qs.get('brand') !== '0',
};
const _pageParams = pageParams;
pageParams = function () { const p = _pageParams(); if (card.size !== 'square') p.set('size', card.size); if (card.cmp !== 'prev') p.set('cmp', card.cmp); if (card.theme !== 'coast') p.set('theme', card.theme); if (!card.brand) p.set('brand', '0'); return p; };
function seg(host, dict, key) {
  host.textContent = '';
  for (const k in dict) {
    const b = MI.el('button', { type: 'button', role: 'radio', 'aria-checked': String(card[key] === k) }, dict[k]);
    b.onclick = () => { card[key] = k; seg(host, dict, key); history.replaceState(null, '', location.pathname + '?' + pageParams()); draw(); };
    host.appendChild(b);
  }
}
function renderCardControls() {
  seg($('i-size'), Object.fromEntries(Object.entries(SIZES).map(([k, z]) => [k, z.name])), 'size');
  seg($('i-cmp'), CMPS, 'cmp');
  seg($('i-theme'), THEMES, 'theme');
  $('i-brand').checked = card.brand && !!(ME && ME.brand && ME.brand.name);
  $('i-brand').disabled = !(ME && ME.brand && ME.brand.name);
  $('i-brand').onchange = () => { card.brand = $('i-brand').checked; history.replaceState(null, '', location.pathname + '?' + pageParams()); draw(); };
}

/* ----- SVG helpers ----- */
const FONT = "Inter, 'Helvetica Neue', Helvetica, Arial, sans-serif";
const xml = v => String(v == null ? '' : v).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' })[c]);
const mctx = document.createElement('canvas').getContext('2d');
const measure = (t, s, w) => { mctx.font = (w || 400) + ' ' + s + 'px ' + FONT; return mctx.measureText(String(t)).width; };
const fit = (t, s, w, maxW, min) => { let x = s; while (x > (min || 8) && measure(t, x, w) > maxW) x -= 1; return x; };
function T(x, top, text, size, weight, fill, o) {
  o = o || {};
  return '<text x="' + x.toFixed(1) + '" y="' + (top + size * 0.8).toFixed(1) + '" font-size="' + size.toFixed(1) + '" font-weight="' + (weight || 400) + '" fill="' + fill + '"' + (o.anchor ? ' text-anchor="' + o.anchor + '"' : '') + (o.ls ? ' letter-spacing="' + (o.ls * size).toFixed(2) + '"' : '') + (o.op ? ' fill-opacity="' + o.op + '"' : '') + '>' + xml(text) + '</text>';
}
const R = (x, y, w, h, r, fill, o) => '<rect x="' + x.toFixed(1) + '" y="' + y.toFixed(1) + '" width="' + Math.max(0, w).toFixed(1) + '" height="' + Math.max(0, h).toFixed(1) + '" rx="' + r + '" fill="' + fill + '"' + (o && o.op != null ? ' fill-opacity="' + o.op + '"' : '') + (o && o.stroke ? ' stroke="' + o.stroke + '" stroke-opacity="' + (o.sop || 1) + '"' : '') + '/>';
const ico = (k, x, y, s, c) => '<g transform="translate(' + x.toFixed(1) + ' ' + y.toFixed(1) + ') scale(' + (s / 24).toFixed(4) + ')" fill="none" stroke="' + c + '" stroke-width="2" stroke-linecap="round" stroke-linejoin="round">' + (ICON_PATHS[k] || '') + '</g>';
const hex = c => { const n = parseInt(c.slice(1), 16); return [n >> 16 & 255, n >> 8 & 255, n & 255]; };
const lum = c => { const [r, g, b] = hex(c).map(v => { v /= 255; return v <= 0.03928 ? v / 12.92 : Math.pow((v + 0.055) / 1.055, 2.4); }); return 0.2126 * r + 0.7152 * g + 0.0722 * b; };
const mix = (a, b, t) => { const x = hex(a), y = hex(b); return '#' + x.map((v, i) => Math.round(v + (y[i] - v) * t).toString(16).padStart(2, '0')).join(''); };

function palette() {
  if (card.theme === 'light') return { bg: ['#ffffff', '#f3f6fb'], waves: ['#e7eef9', '#dbe6f6'], ink: '#0f172a', sub: '#475569', panel: '#ffffff', panelOp: 1, line: '#e2e8f0', accent: '#0b63e5', good: '#157a45', bad: '#b42318', neutral: '#475569' };
  if (card.theme === 'brand' && ME && ME.primary) {
    const p = ME.primary, a = ME.accent || mix(p, '#ffffff', 0.35), dark = lum(p) < 0.4;
    return { bg: [p, mix(p, '#000000', 0.25)], waves: [mix(p, '#ffffff', 0.12), mix(p, '#ffffff', 0.2)], ink: dark ? '#ffffff' : '#0f172a', sub: dark ? '#e2e8f0' : '#334155', panel: '#ffffff', panelOp: 0.95, line: 'none', accent: lum(a) > 0.6 ? mix(a, '#000000', 0.45) : a, good: '#157a45', bad: '#b42318', neutral: '#475569', panelInk: '#0f172a' };
  }
  return { bg: ['#8fd3f4', '#e6f6fb'], waves: ['#5fb7d9', '#2f8fbf'], sand: '#f6e7c8', ink: '#0b2540', sub: '#24486b', panel: '#ffffff', panelOp: 0.86, line: 'none', accent: '#0b63e5', good: '#157a45', bad: '#b42318', neutral: '#475569' };
}

function delta(k, cur, ref) {
  const d = MI.delta(cur, ref, FORMATS[k], 'up');
  if (!d) return null;
  const word = d.dir === 'up' ? 'Up' : d.dir === 'down' ? 'Down' : 'Flat';
  const tone = !GOOD[k] || d.dir === 'flat' ? 'neutral' : d.dir === GOOD[k] ? 'good' : 'bad';
  return { text: (d.dir === 'up' ? '▲ ' : d.dir === 'down' ? '▼ ' : '') + word + ' ' + d.text.replace(/^[+−]/, ''), tone };
}

function tile(x, y, w, h, k, P, big) {
  const m = REPORT.metrics[k], ref = card.cmp === 'ly' ? m.ly : m.prev;
  const ink = P.panelInk || P.ink, pad = Math.max(16, Math.min(w, h) * 0.09);
  let s = R(x, y, w, h, Math.min(28, h * 0.12), P.panel, { op: P.panelOp, stroke: P.line !== 'none' ? P.line : null });
  const label = LABELS[k], lsz = big ? Math.min(h * 0.12, 40) : Math.min(h * 0.14, w * 0.075, 34);
  const isz = lsz * 1.25;
  s += ico(k, x + pad, y + pad - isz * 0.05, isz, P.accent);
  s += T(x + pad + isz * 1.35, y + pad + (isz - lsz) / 2, label, fit(label, lsz, 700, w - pad * 2 - isz * 1.35, 12), 700, ink);
  const val = MI.fmt(m.cur, FORMATS[k]);
  const vsz = fit(val, big ? Math.min(h * 0.42, w * 0.2) : Math.min(h * 0.36, w * 0.22), 800, w - pad * 2, 20);
  const vy = y + (big ? h * 0.3 : pad + lsz * 1.35);
  s += T(x + pad, vy, val, vsz, 800, ink, { ls: -0.02 });
  const d = delta(k, m.cur, ref);
  const dsz = Math.max(14, lsz * 0.85), refLabel = ref == null ? '' : (card.cmp === 'ly' ? REPORT.ly : REPORT.prev);
  const dt = d ? d.text : 'No change data';
  const dy = y + h - pad - dsz * 1.05;
  s += T(x + pad, dy, dt, fit(dt, dsz, 700, w - pad * 2, 11), 700, d ? P[d.tone] : P.neutral);
  if (refLabel && big && d) s += T(x + pad + measure(dt, dsz, 700) + dsz * 0.6, dy, 'vs ' + refLabel.label, dsz, 500, P.neutral);
  return s;
}

function layout(W, H) {
  const g = Math.round(Math.min(W, H) * 0.025), M = Math.round(Math.min(W, H) * 0.055);
  if (W / H > 1.4) {  // landscape: hero left, five tiles right
    const top = H * 0.25, bot = H - M - H * 0.08, lw = W * 0.4;
    const cw = (W - 2 * M - lw - 2 * g) / 2, rh = (bot - top - 2 * g) / 3;
    const t = [[M, top, lw, bot - top]];
    for (let i = 0; i < 5; i++) t.push([M + lw + g + (i % 2) * (cw + g), top + Math.floor(i / 2) * (rh + g), i === 4 ? cw * 2 + g : cw, rh]);
    return { M, g, head: [M, M * 0.75, W - 2 * M, top - M * 1.1], tiles: t, foot: [M, bot + g * 0.6, W - 2 * M, H - bot - g * 0.6 - M * 0.4] };
  }
  const story = H / W > 1.5;
  const headH = story ? H * 0.17 : H * 0.17, footH = story ? H * 0.12 : H * 0.1;
  const top = M + headH, bot = H - M - footH, cw = (W - 2 * M - g) / 2;
  const heroH = (bot - top) * (story ? 0.24 : 0.27);
  const rows = 3, rh = (bot - top - heroH - g * rows) / rows;
  const t = [[M, top, W - 2 * M, heroH]];
  for (let i = 0; i < 5; i++) t.push([M + (i % 2) * (cw + g), top + heroH + g + Math.floor(i / 2) * (rh + g), i === 4 ? W - 2 * M : cw, rh]);
  return { M, g, head: [M, M * 0.8, W - 2 * M, headH - M * 0.4], tiles: t, foot: [M, bot + g, W - 2 * M, footH - g] };
}

function background(W, H, P) {
  let s = '<defs><linearGradient id="ig-bg" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stop-color="' + P.bg[0] + '"/><stop offset="1" stop-color="' + P.bg[1] + '"/></linearGradient></defs>';
  s += R(0, 0, W, H, 0, 'url(#ig-bg)');
  if (card.theme === 'coast') {
    s += '<circle cx="' + (W * 0.93) + '" cy="' + (Math.min(W, H) * 0.05) + '" r="' + (Math.min(W, H) * 0.1) + '" fill="#fff6d5" fill-opacity=".85"/>';
    const wave = (y, amp, c, op) => { let d = 'M0 ' + y; for (let x = 0; x <= W; x += W / 6) d += ' Q' + (x + W / 12) + ' ' + (y - amp) + ' ' + (x + W / 6) + ' ' + y; return '<path d="' + d + ' L' + W + ' ' + H + ' L0 ' + H + ' Z" fill="' + c + '" fill-opacity="' + op + '"/>'; };
    s += wave(H * 0.62, H * 0.025, P.waves[0], 0.35) + wave(H * 0.72, H * 0.02, P.waves[1], 0.35) + wave(H * 0.86, H * 0.015, P.sand, 0.9);
  } else {
    const wave = (y, amp, c, op) => { let d = 'M0 ' + y; for (let x = 0; x <= W; x += W / 4) d += ' Q' + (x + W / 8) + ' ' + (y - amp) + ' ' + (x + W / 4) + ' ' + y; return '<path d="' + d + ' L' + W + ' ' + H + ' L0 ' + H + ' Z" fill="' + c + '" fill-opacity="' + op + '"/>'; };
    s += wave(H * 0.8, H * 0.03, P.waves[0], 0.6) + wave(H * 0.9, H * 0.02, P.waves[1], 0.6);
  }
  return s;
}

function buildSvg(fontCss) {
  const z = SIZES[card.size], W = z.w, H = z.h, P = palette(), L = layout(W, H);
  let s = '<svg xmlns="http://www.w3.org/2000/svg" xmlns:xlink="http://www.w3.org/1999/xlink" viewBox="0 0 ' + W + ' ' + H + '" width="' + W + '" height="' + H + '" font-family="' + xml(FONT) + '">';
  if (fontCss) s += '<style>' + fontCss + '</style>';
  s += background(W, H, P);
  const [hx, hy, hw, hh] = L.head;
  const title = areaName() + ' Market Snapshot', tw0 = card.theme === 'coast' ? hw * 0.8 : hw;
  const tsz = fit(title, hh * 0.36, 800, tw0, 18);
  s += T(hx, hy, title, tsz, 800, P.ink, { ls: -0.015 });
  const per = REPORT.period.label, psz = Math.min(hh * 0.26, tsz * 0.8);
  s += T(hx, hy + tsz * 1.12, per, psz, 700, P.accent === '#0b63e5' && card.theme === 'coast' ? '#0b4f9c' : P.accent);
  const ref = card.cmp === 'ly' ? REPORT.ly : REPORT.prev;
  const filt = REPORT.summary.charAt(0).toUpperCase() + REPORT.summary.slice(1) + (ref ? ' · changes vs ' + ref.label : '');
  s += T(hx, hy + tsz * 1.12 + psz * 1.25, filt, fit(filt, psz * 0.62, 500, tw0, 11), 500, P.sub);
  L.tiles.forEach((t, i) => { s += tile(t[0], t[1], t[2], t[3], METRICS6[i], P, i === 0); });
  // footer: branding or association, plus source
  const [fx, fy, fw, fh] = L.foot, b = card.brand && ME && ME.brand && ME.brand.name ? ME.brand : null;
  const fsz = Math.min(fh * 0.27, 30), ink = card.theme === 'coast' ? '#3b2f1e' : P.sub;
  let tx = fx;
  if (b && IMG.photo) {
    const r = Math.min(fh * 0.42, 70), cx = fx + r, cy = fy + fh * 0.42;
    s += '<clipPath id="ig-ph"><circle cx="' + cx + '" cy="' + cy + '" r="' + r + '"/></clipPath><image href="' + IMG.photo + '" x="' + (cx - r) + '" y="' + (cy - r) + '" width="' + 2 * r + '" height="' + 2 * r + '" preserveAspectRatio="xMidYMid slice" clip-path="url(#ig-ph)"/>';
    tx = fx + 2 * r + fsz * 0.7;
  }
  const logoW = b && IMG.logo ? Math.min(fw * 0.22, 260) : 0;
  const tw = fw - (tx - fx) - (logoW ? logoW + fsz : 0);
  if (b) {
    s += T(tx, fy + fh * 0.06, b.name, fit(b.name, fsz, 800, tw, 12), 800, ink);
    const l2 = [b.title, b.brokerage].filter(Boolean).join(' · '), l3 = [b.phone, b.email].filter(Boolean).join(' · ');
    if (l2) s += T(tx, fy + fh * 0.06 + fsz * 1.2, l2, fit(l2, fsz * 0.7, 500, tw, 10), 500, ink);
    if (l3) s += T(tx, fy + fh * 0.06 + fsz * 2.05, l3, fit(l3, fsz * 0.7, 500, tw, 10), 500, ink);
  } else {
    s += T(tx, fy + fh * 0.1, 'Coconut Coast Organization of REALTORS®', fit('Coconut Coast Organization of REALTORS®', fsz * 0.85, 800, tw, 12), 800, ink);
  }
  if (logoW) s += '<image href="' + IMG.logo + '" x="' + (fx + fw - logoW) + '" y="' + (fy) + '" width="' + logoW + '" height="' + (fh * 0.7) + '" preserveAspectRatio="xMaxYMid meet"/>';
  const ssz = fit(SOURCE, Math.max(10, Math.min(W, H) * 0.012), 400, fw, 8);
  s += T(fx, H - L.M * 0.3 - ssz, SOURCE, ssz, 400, ink, { op: 0.75 });
  return s + '</svg>';
}

let IMG = { photo: null, logo: null, ready: false };
async function toDataUrl(url) {
  if (!url) return null;
  try { const blob = await (await fetch(url, { credentials: 'same-origin' })).blob(); return await new Promise(r => { const f = new FileReader(); f.onload = () => r(f.result); f.onerror = () => r(null); f.readAsDataURL(blob); }); }
  catch (e) { return null; }
}
async function loadImages() {
  if (IMG.ready || !ME || !ME.brand) return;
  IMG.ready = true;
  [IMG.photo, IMG.logo] = await Promise.all([toDataUrl(ME.brand.photo), toDataUrl(ME.brand.logo)]);
}
function draw() {
  if (!REPORT) return;
  const z = SIZES[card.size], paper = $('ig-paper');
  paper.className = 'ig-paper' + (card.size === 'story' ? ' tall' : card.size === 'letter' ? ' letter' : '');
  paper.innerHTML = buildSvg('');
  if (!IMG.ready && card.brand) loadImages().then(draw);
}
let FONT_CSS = null;
async function embeddedFonts() {
  if (FONT_CSS !== null) return FONT_CSS;
  try {
    const css = await (await fetch('https://fonts.googleapis.com/css2?family=Inter:wght@400;500;700;800&display=swap')).text();
    const blocks = css.split('/* ').filter(b => b.startsWith('latin */'));
    const faces = await Promise.all(blocks.map(async b => {
      const url = (b.match(/url\((https:[^)]+)\)/) || [])[1], weight = (b.match(/font-weight:\s*(\d+)/) || [])[1];
      if (!url || !weight) return '';
      const buf = new Uint8Array(await (await fetch(url)).arrayBuffer());
      let bin = ''; for (let i = 0; i < buf.length; i += 0x8000) bin += String.fromCharCode.apply(null, buf.subarray(i, i + 0x8000));
      return "@font-face{font-family:Inter;font-style:normal;font-weight:" + weight + ";src:url(data:font/woff2;base64," + btoa(bin) + ") format('woff2');}";
    }));
    FONT_CSS = faces.join('');
  } catch (e) { FONT_CSS = ''; }
  return FONT_CSS;
}
const fileName = ext => ('market-snapshot-' + areaName() + '-' + REPORT.period.label + '-' + SIZES[card.size].file).toLowerCase().replace(/[^a-z0-9-]+/g, '-').replace(/-+/g, '-') + '.' + ext;
$('x-png').onclick = async () => {
  if (!REPORT) return;
  const btn = $('x-png'); btn.disabled = true;
  try {
    await loadImages();
    const z = SIZES[card.size];
    const url = URL.createObjectURL(new Blob([buildSvg(await embeddedFonts())], { type: 'image/svg+xml' }));
    const img = new Image();
    await new Promise((res, rej) => { img.onload = res; img.onerror = () => rej(new Error('Could not draw the card')); img.src = url; });
    const c = document.createElement('canvas'); c.width = z.w * z.scale; c.height = z.h * z.scale;
    const ctx = c.getContext('2d'); ctx.drawImage(img, 0, 0, c.width, c.height);
    await new Promise(r => setTimeout(r, 60)); ctx.drawImage(img, 0, 0, c.width, c.height);  // Safari draws embedded fonts on the second pass
    URL.revokeObjectURL(url);
    const blob = await new Promise(r => c.toBlob(r, 'image/png'));
    const a = MI.el('a', { href: URL.createObjectURL(blob), download: fileName('png') });
    document.body.appendChild(a); a.click(); a.remove();
    toast('Infographic downloaded');
  } catch (e) { toast(e.message || 'Download failed'); }
  finally { btn.disabled = false; }
};
$('x-pdf').onclick = async () => {
  if (!REPORT) return;
  const keep = card.size; card.size = 'letter';
  await loadImages();
  $('print-area').innerHTML = buildSvg('');
  card.size = keep;
  await document.fonts.ready;
  window.print();
};
$('x-caption').onclick = async () => {
  if (!REPORT) return;
  const ref = card.cmp === 'ly' ? REPORT.ly : REPORT.prev, parts = [];
  for (const k of METRICS6.slice(0, 4)) {
    const m = REPORT.metrics[k], d = delta(k, m.cur, card.cmp === 'ly' ? m.ly : m.prev);
    parts.push(LABELS[k] + ': ' + MI.fmt(m.cur, FORMATS[k]) + (d ? ' (' + d.text.replace(/[▲▼] /, '').toLowerCase() + (ref ? ' vs ' + ref.label : '') + ')' : ''));
  }
  const text = areaName() + ' market, ' + REPORT.period.label + '\n' + parts.join('\n') + '\nAsk me what this means for your home. #SWFLRealEstate';
  try { await navigator.clipboard.writeText(text); toast('Caption copied'); } catch (e) { prompt('Copy this caption', text); }
};
`;
