/**
 * market-insights/explore.js
 *
 * The explorer (members only): every Domus filter, breakout, period type and chart view, on the custom engine
 * in query.js. The selection lives in the URL, so any view can be shared or bookmarked. All API values are
 * written with textContent or as SVG text, never as HTML.
 */

import { CLIENT_LIB, scriptJson, icon } from './client.js';
import { renderShell } from './shell.js';
import { DRILL_HTML, DRILL_CSS, DRILL_JS } from './drill.js';
import { ALL_METRICS, SOURCE_NOTE } from './metrics-meta.js';

export function renderExplore({ member, hubUrl } = {}) {
    const body = `
<main class="wrap ex">
  <section class="ph">
    <div class="ph-l">
      <p class="eyebrow">Market explorer</p>
      <h1 id="ex-title">Median sale price</h1>
      <p class="hero-sub" id="ex-sub">Loading…</p>
    </div>
    <div class="ph-r no-print">
      <button class="btn ghost" id="act-link" type="button">${icon('link')}Copy link</button>
      <button class="btn ghost" id="act-png" type="button">${icon('image')}Chart image</button>
      <button class="btn ghost" id="act-csv" type="button">${icon('download')}CSV</button>
      <button class="btn" id="act-print" type="button">${icon('print')}Print</button>
    </div>
  </section>

  <div class="ex-grid">
    <aside class="card ex-f no-print" aria-label="Filters">
      <div class="ex-fh"><h2>Filters</h2><button class="lnk" id="f-reset" type="button">Reset</button></div>
      <div class="fg"><span class="fl">Property type</span><div class="chips" id="f-type"></div></div>
      <div class="fg"><span class="fl">Building style</span><div class="chips" id="f-subtype"></div></div>
      <div class="fg"><span class="fl">County</span><div class="chips" id="f-county"></div></div>
      <div class="fg"><span class="fl">City</span><div class="pick" id="f-city"></div></div>
      <div class="fg"><span class="fl">ZIP code</span><div class="pick" id="f-zip"></div></div>
      <div class="fg" id="fg-area" hidden><span class="fl">MLS area</span><div class="pick" id="f-mlsarea"></div></div>
      <div class="fg"><span class="fl">Subdivision</span>
        <div class="sub-box"><input type="text" id="f-sub-q" placeholder="Search subdivisions" autocomplete="off" aria-label="Search subdivisions"><div class="sub-list" id="f-sub-list" hidden></div></div>
        <div class="chips sel" id="f-sub"></div></div>
      <div class="fg"><span class="fl">Waterfront</span><div class="chips" id="f-water"></div></div>
      <div class="fg two"><div><span class="fl">New construction</span><div class="chips" id="f-newcon"></div></div>
        <div><span class="fl">Private pool</span><div class="chips" id="f-pool"></div></div></div>
      <div class="fg"><span class="fl">Ranges</span><div class="ranges" id="f-ranges"></div></div>
    </aside>

    <div class="ex-main">
      <section class="card ex-ctl no-print" aria-label="Chart settings">
        <label class="f f-metric not-yoy"><span>Metric</span><select id="c-metric"></select></label>
        <div class="f"><span>View</span><div class="seg" id="c-view" role="radiogroup" aria-label="View"></div></div>
        <div class="f" id="f-window" hidden><span>Compare</span><div class="seg" id="c-window" role="radiogroup" aria-label="Compare window"></div></div>
        <div class="f not-yoy"><span>Period</span><div class="seg" id="c-grain" role="radiogroup" aria-label="Period type"></div></div>
        <div class="f f-range not-yoy"><span>From – to</span><div class="rng"><select id="c-from" aria-label="From"></select><select id="c-to" aria-label="To"></select></div></div>
        <label class="f not-yoy"><span>Break out by</span><select id="c-breakout"></select></label>
        <label class="f not-yoy"><span>Compare to</span><select id="c-cmp"><option value="year">Same period last year</option><option value="prev">Previous period</option></select></label>
        <label class="f tog not-yoy"><input type="checkbox" id="c-ly"><span>Show comparison</span></label>
        <label class="f tog not-yoy"><input type="checkbox" id="c-rate"><span>Show mortgage rate</span></label>
      </section>

      <section id="yoy" hidden>
        <section class="card">
          <div class="card-h"><div><h2 id="yoy-h">This year vs last year</h2><p class="muted" id="yoy-sub"></p></div></div>
          <div id="funnel" class="funnel"></div>
          <p class="click-hint no-print">Click a circle, ring or chart point to see the listings behind it.</p>
        </section>
        <section class="rings" id="rings"></section>
        <div class="yoy-charts" id="yoy-charts"></div>
      </section>

      <section class="card hl not-yoy" id="hl" aria-live="polite"></section>

      <section class="card not-yoy">
        <div class="card-h"><div><h2 id="chart-h">Trend</h2><p class="muted" id="chart-note"></p></div></div>
        <div id="chart" class="ex-chart"></div>
        <div class="legend" id="legend"></div>
        <p class="click-hint no-print">Click any point or bar to see the listings behind it.</p>
        <p class="how" id="how"></p>
      </section>

      <section class="card not-yoy">
        <div class="card-h"><div><h2>The numbers</h2><p class="muted">Every value in the chart. Download as CSV above.</p></div></div>
        <div class="tbl-wrap"><table class="tbl" id="tbl"></table></div>
      </section>

      <details class="card defs no-print">
        <summary><h2>How every metric is calculated</h2></summary>
        <dl id="defs"></dl>
      </details>
      <p class="src">${SOURCE_NOTE}</p>
    </div>
  </div>
</main>
${DRILL_HTML}`;

    const script = `
${CLIENT_LIB}
${DRILL_JS}
const METRICS = ${scriptJson(ALL_METRICS)};
const SOURCE = ${scriptJson(SOURCE_NOTE)};
${EXPLORE_JS}`;
    return renderShell({ title: 'Explorer · Market Insights', active: 'explore', member, hubUrl, body, script, css: EXPLORE_CSS });
}

const EXPLORE_CSS = `
.ex { padding-bottom: 40px; }
.ph { display: flex; justify-content: space-between; align-items: flex-end; gap: 16px; flex-wrap: wrap; margin: 26px 0 18px; }
.eyebrow { margin: 0 0 6px; font-size: 12.5px; font-weight: 700; letter-spacing: .06em; text-transform: uppercase; color: var(--mi-accent); }
.ph h1 { margin: 0; font-size: 30px; letter-spacing: -.02em; }
.hero-sub { margin: 6px 0 0; color: var(--mi-muted); font-size: 15px; max-width: 760px; }
.ph-r { display: flex; gap: 8px; flex-wrap: wrap; }
.ex-grid { display: grid; grid-template-columns: 300px minmax(0, 1fr); gap: 18px; align-items: start; }
.ex-f { position: sticky; top: 76px; max-height: calc(100vh - 92px); overflow: auto; padding: 18px; }
.ex-fh { display: flex; justify-content: space-between; align-items: center; margin-bottom: 6px; }
.lnk { background: none; border: 0; color: var(--mi-accent); font: inherit; font-size: 13.5px; font-weight: 600; cursor: pointer; padding: 4px; }
.fg { padding: 12px 0; border-top: 1px solid var(--mi-line); }
.fg:first-of-type { border-top: 0; }
.fg.two { display: grid; grid-template-columns: 1fr 1fr; gap: 10px; }
.fl { display: block; font-size: 12.5px; font-weight: 700; color: var(--mi-muted); margin-bottom: 8px; }
.chips { display: flex; flex-wrap: wrap; gap: 6px; }
.chip { padding: 5px 11px; font-size: 12.5px; }
.chips.sel .chip { background: var(--mi-accent-weak); color: var(--mi-accent); border-color: var(--mi-accent); }
.pick { display: grid; gap: 6px; }
.pick > input, .sub-box input { width: 100%; }
.pick-list input { width: auto; margin: 0; flex: none; }
.pick-list { max-height: 168px; overflow: auto; border: 1px solid var(--mi-line); border-radius: 10px; padding: 4px; }
.pick-list label { display: flex; justify-content: flex-start; text-align: left; gap: 8px; align-items: center; padding: 5px 6px; border-radius: 6px; font-size: 13.5px; cursor: pointer; }
.pick-list label:hover { background: var(--mi-surface-2); }
.pick-list small { margin-left: auto; color: var(--mi-muted); }
.sub-box { position: relative; }
.sub-list { position: absolute; z-index: 20; left: 0; right: 0; top: 42px; background: var(--mi-surface); border: 1px solid var(--mi-line); border-radius: 10px; box-shadow: var(--mi-shadow-lg); max-height: 240px; overflow: auto; padding: 4px; }
.sub-list button { display: flex; width: 100%; justify-content: space-between; gap: 8px; border: 0; background: none; font: inherit; font-size: 13.5px; color: var(--mi-text); padding: 7px 8px; border-radius: 6px; cursor: pointer; text-align: left; }
.sub-list button:hover { background: var(--mi-surface-2); }
.sub-list small { color: var(--mi-muted); }
#f-sub { margin-top: 8px; }
.ranges { display: grid; gap: 8px; }
.rg { display: grid; grid-template-columns: 74px 1fr 1fr; gap: 6px; align-items: center; font-size: 13px; }
.rg input { width: 100%; min-width: 0; padding: 7px 8px; font: inherit; font-size: 13px; color: var(--mi-text); background: var(--mi-surface); border: 1px solid var(--mi-line); border-radius: 8px; }
.ex-ctl { display: flex; flex-wrap: wrap; gap: 14px 18px; align-items: flex-end; margin-bottom: 18px; padding: 16px 18px; }
.f { display: grid; gap: 6px; }
.f > span { font-size: 12.5px; font-weight: 700; color: var(--mi-muted); }
.f-metric select { min-width: 250px; }
.rng { display: flex; gap: 6px; }
.seg { display: inline-flex; background: var(--mi-surface-2); border: 1px solid var(--mi-line); border-radius: 10px; padding: 3px; gap: 2px; }
.seg button { border: 0; background: none; font: inherit; font-size: 13px; font-weight: 600; color: var(--mi-muted); padding: 6px 10px; border-radius: 7px; cursor: pointer; white-space: nowrap; }
.seg button[aria-checked="true"] { background: var(--mi-surface); color: var(--mi-text); box-shadow: var(--mi-shadow); }
.seg button:disabled { opacity: .4; cursor: default; }
.tog { display: flex; gap: 8px; align-items: center; font-size: 14px; font-weight: 600; padding-bottom: 9px; cursor: pointer; }
.tog span { color: var(--mi-text) !important; font-size: 14px !important; }
.card { margin-bottom: 18px; }
.card-h { display: flex; justify-content: space-between; gap: 14px; margin-bottom: 8px; }
.ex-chart { min-height: 340px; }
.legend { display: flex; flex-wrap: wrap; gap: 8px 16px; margin-top: 10px; font-size: 13px; }
.legend span { display: inline-flex; align-items: center; gap: 6px; }
.legend i { width: 12px; height: 12px; border-radius: 3px; display: inline-block; }
.legend i.dash { height: 0; border-top: 2px dashed; border-radius: 0; width: 16px; }
.how { margin: 14px 0 0; padding: 12px 14px; background: var(--mi-surface-2); border-radius: 10px; font-size: 13.5px; color: var(--mi-muted); }
.how b { color: var(--mi-text); }
.tbl-wrap { overflow: auto; max-height: 460px; }
.tbl { border-collapse: collapse; width: 100%; font-size: 13.5px; font-variant-numeric: tabular-nums; }
.tbl th, .tbl td { padding: 8px 10px; border-bottom: 1px solid var(--mi-line); text-align: right; white-space: nowrap; }
.tbl th:first-child, .tbl td:first-child { text-align: left; }
.tbl thead th { position: sticky; top: 0; background: var(--mi-surface); font-size: 12.5px; color: var(--mi-muted); }
.defs summary { cursor: pointer; list-style: none; }
.defs summary h2 { display: inline; }
.defs dl { margin: 14px 0 0; display: grid; grid-template-columns: 240px 1fr; gap: 10px 18px; font-size: 13.5px; }
.defs dt { font-weight: 700; } .defs dd { margin: 0; color: var(--mi-muted); }
.src { font-size: 12px; color: var(--mi-muted); }
.funnel svg { display: block; width: 100%; height: auto; }
.funnel .fc { cursor: pointer; } .funnel .fc:hover circle.ring { stroke-width: 18; }
.funnel text { font-family: var(--mi-font); }
.rings { display: grid; grid-template-columns: repeat(auto-fit, minmax(230px, 1fr)); gap: 14px; margin-bottom: 18px; }
.rcard { display: flex; gap: 14px; align-items: center; background: var(--mi-surface); border: 1px solid var(--mi-line); border-radius: var(--mi-radius); padding: 16px; box-shadow: var(--mi-shadow); cursor: pointer; text-align: left; font: inherit; color: var(--mi-text); }
.rcard:hover { border-color: var(--mi-accent); }
.ring { width: 92px; height: 92px; flex: none; border-radius: 50%; border: 8px solid; display: grid; place-items: center; background: var(--mi-surface); }
.ring b { font-size: 17px; letter-spacing: -.01em; }
.rcard .rl { display: grid; gap: 5px; font-size: 13px; color: var(--mi-muted); }
.rcard .rl strong { color: var(--mi-text); font-size: 14.5px; }
.yoy-charts { display: grid; grid-template-columns: 1fr 1fr; gap: 0 18px; }
.yoy-charts h3 { margin: 0 0 6px; font-size: 15.5px; }
@media (max-width: 900px) { .yoy-charts { grid-template-columns: minmax(0, 1fr); } }
.hl { display: flex; flex-wrap: wrap; gap: 14px 28px; align-items: center; padding: 18px 22px; cursor: pointer; }
.hl .hl-main small { display: block; font-size: 12.5px; color: var(--mi-muted); font-weight: 600; text-transform: uppercase; letter-spacing: .04em; }
.hl .hl-main b { display: block; font-size: 34px; letter-spacing: -.02em; line-height: 1.15; }
.hl .hl-cmp { display: flex; flex-direction: column; gap: 2px; padding-left: 22px; border-left: 1px solid var(--mi-line); }
.hl .hl-cmp .pill { align-self: flex-start; font-weight: 700; font-size: 14px; border-radius: 999px; padding: 3px 10px; }
.hl .hl-cmp span { font-size: 13px; color: var(--mi-muted); }
.hl .hl-note { flex-basis: 100%; font-size: 13px; color: var(--mi-muted); margin: 0; }
@media (max-width: 640px) { .hl .hl-cmp { padding-left: 0; border-left: 0; } }
.click-hint { font-size: 12.5px; color: var(--mi-muted); margin: 6px 0 0; }
${DRILL_CSS}
.ex-grid > *, .ex-main > * { min-width: 0; }
.ex-ctl .f { min-width: 0; max-width: 100%; }
.seg { max-width: 100%; overflow-x: auto; scrollbar-width: none; }
@media (max-width: 980px) {
  .ex-grid { grid-template-columns: minmax(0, 1fr); }
  .ph h1 { font-size: 25px; }
  .f-metric, .f-metric select { width: 100%; min-width: 0; }
  .ex-f { position: static; max-height: none; }
  .defs dl { grid-template-columns: 1fr; }
}
@media print {
  .ex-grid { display: block; }
  .card { box-shadow: none; break-inside: avoid; }
  .tbl-wrap { max-height: none; overflow: visible; }
}
`;

const EXPLORE_JS = String.raw`
const $ = id => document.getElementById(id);
const COLORS = ['var(--mi-accent)', 'var(--mi-accent-2)', '#7c5cc4', '#2f9e6b', '#c2417a', '#0e9fb3', '#a3741c', '#5b6b82', '#d4553a', '#3f7d2c'];
const RATE_COLOR = '#8a94a6';
const LIST_KEYS = ['type', 'subtype', 'county', 'city', 'zip', 'mlsarea', 'sub', 'water', 'newcon', 'pool'];
const RANGES = [['price', 'Price', 25000], ['sqft', 'Sq ft', 100], ['beds', 'Beds', 1], ['baths', 'Baths', 1], ['year', 'Year built', 1], ['acres', 'Acres', 0.1]];
const VIEWS = { trend: 'Trend', dist: 'Price distribution', compare: 'Comparison', yoy: 'Year vs year' };
const WINDOWS = { ytd: 'Year to date', '12m': 'Last 12 months', '3m': 'Last 3 months', '1m': 'Last month' };
const GRAINS = { month: 'Monthly', week: 'Weekly', quarter: 'Quarterly', ytd: 'YTD', year: 'Full year' };
const DEFAULT_RANGE = { month: 24, quarter: 12, week: 26, ytd: 8, year: 8 };

let OPT = null, LISTS = null, last = null, reqId = 0;
const qs = new URLSearchParams(location.search);
const state = {
  metric: METRICS[qs.get('metric')] ? qs.get('metric') : 'median_sold_price',
  view: VIEWS[qs.get('view')] ? qs.get('view') : 'trend',
  grain: GRAINS[qs.get('grain')] ? qs.get('grain') : 'month',
  from: qs.get('from') || '', to: qs.get('to') || '',
  breakout: qs.get('breakout') || 'none',
  rate: qs.get('rate') === '1',
  cmp: qs.get('cmp') === 'prev' ? 'prev' : 'year',
  ly: qs.get('ly') !== '0',
  window: WINDOWS[qs.get('window')] ? qs.get('window') : 'ytd',
  f: {}, r: {},
};
for (const k of LIST_KEYS) state.f[k] = qs.getAll(k).flatMap(v => k === 'sub' || k === 'mlsarea' ? [v] : v.split(',')).filter(Boolean);
for (const [k] of RANGES) state.r[k] = [qs.get(k + '_min') || '', qs.get(k + '_max') || ''];

function params(extra) {
  const p = new URLSearchParams();
  p.set('metric', state.metric); p.set('view', state.view); p.set('grain', state.grain);
  if (state.from) p.set('from', state.from);
  if (state.to) p.set('to', state.to);
  if (state.breakout !== 'none') p.set('breakout', state.breakout);
  if (state.rate) p.set('rate', '1');
  if (state.cmp !== 'year') p.set('cmp', state.cmp);
  if (!state.ly) p.set('ly', '0');
  if (state.view === 'yoy') p.set('window', state.window);
  for (const k of LIST_KEYS) for (const v of state.f[k]) p.append(k, v);
  for (const [k] of RANGES) { const [a, b] = state.r[k]; if (a !== '') p.set(k + '_min', a); if (b !== '') p.set(k + '_max', b); }
  for (const k in extra || {}) p.set(k, extra[k]);
  return p;
}
function syncUrl() { history.replaceState(null, '', '/explore?' + params()); }

/* ---------- small widgets ---------- */
function chipGroup(host, items, key, single) {
  host.textContent = '';
  for (const [value, label] of items) {
    const b = MI.el('button', { type: 'button', class: 'chip', role: single ? 'radio' : 'checkbox' }, label);
    const on = () => state.f[key].includes(value);
    b.setAttribute('aria-checked', String(on()));
    b.onclick = () => {
      if (single) state.f[key] = on() ? [] : [value];
      else state.f[key] = on() ? state.f[key].filter(v => v !== value) : [...state.f[key], value];
      chipGroup(host, items, key, single); changed();
    };
    host.appendChild(b);
  }
}
function segGroup(host, dict, key, disabled) {
  host.textContent = '';
  for (const k in dict) {
    const b = MI.el('button', { type: 'button', role: 'radio', 'aria-checked': String(state[key] === k) }, dict[k]);
    if (disabled && disabled(k)) b.disabled = true;
    b.onclick = () => { if (state[key] === k) return; state[key] = k; if (key === 'view' && k === 'compare' && state.breakout === 'none') state.breakout = 'type'; if (key === 'grain') { state.from = ''; state.to = ''; fillRange(); } renderControls(); changed(); };
    host.appendChild(b);
  }
}
function picker(host, items, key, placeholder) {
  host.textContent = '';
  const q = MI.el('input', { type: 'text', placeholder, 'aria-label': placeholder });
  const list = MI.el('div', { class: 'pick-list' });
  const draw = () => {
    list.textContent = '';
    const t = q.value.trim().toLowerCase();
    const sel = items.filter(i => state.f[key].includes(i.value));
    const rest = items.filter(i => !state.f[key].includes(i.value) && (!t || i.label.toLowerCase().includes(t)));
    for (const i of [...sel, ...rest].slice(0, 200)) {
      const lab = MI.el('label');
      const cb = MI.el('input', { type: 'checkbox' }); cb.checked = state.f[key].includes(i.value);
      cb.onchange = () => { state.f[key] = cb.checked ? [...state.f[key], i.value] : state.f[key].filter(v => v !== i.value); draw(); changed(); };
      lab.appendChild(cb); lab.appendChild(MI.el('span', {}, i.label)); lab.appendChild(MI.el('small', {}, i.sales.toLocaleString('en-US')));
      list.appendChild(lab);
    }
  };
  q.oninput = draw;
  host.appendChild(q); host.appendChild(list);
  host._draw = draw; draw();
}
function subChips() {
  const host = $('f-sub'); host.textContent = '';
  for (const v of state.f.sub) {
    const b = MI.el('button', { type: 'button', class: 'chip', 'aria-label': 'Remove ' + v }, titleCase(v) + ' ×');
    b.onclick = () => { state.f.sub = state.f.sub.filter(x => x !== v); subChips(); changed(); };
    host.appendChild(b);
  }
}
const titleCase = s => s.toLowerCase().replace(/(^|[\s.-])([a-z])/g, (_, p, c) => p + c.toUpperCase());

let subTimer = null;
$('f-sub-q').oninput = () => {
  clearTimeout(subTimer);
  const t = $('f-sub-q').value.trim();
  if (t.length < 2) { $('f-sub-list').hidden = true; return; }
  subTimer = setTimeout(async () => {
    const r = await MI.api('subdivisions', { q: t }).catch(() => ({ results: [] }));
    const box = $('f-sub-list'); box.textContent = '';
    for (const s of r.results) {
      const b = MI.el('button', { type: 'button' });
      b.appendChild(MI.el('span', {}, s.label)); b.appendChild(MI.el('small', {}, s.listings.toLocaleString('en-US') + ' listings'));
      b.onclick = () => { if (!state.f.sub.includes(s.value)) state.f.sub.push(s.value); $('f-sub-q').value = ''; box.hidden = true; subChips(); changed(); };
      box.appendChild(b);
    }
    if (!r.results.length) box.appendChild(MI.el('div', { class: 'muted', style: 'padding:8px' }, 'No matches'));
    box.hidden = false;
  }, 250);
};
document.addEventListener('click', e => { if (!e.target.closest('.sub-box')) $('f-sub-list').hidden = true; });

function ranges() {
  const host = $('f-ranges'); host.textContent = '';
  for (const [k, label, step] of RANGES) {
    const row = MI.el('div', { class: 'rg' });
    row.appendChild(MI.el('span', {}, label));
    ['Min', 'Max'].forEach((m, i) => {
      const inp = MI.el('input', { type: 'number', min: '0', step: String(step), placeholder: m, 'aria-label': label + ' ' + m.toLowerCase(), inputmode: 'decimal' });
      inp.value = state.r[k][i];
      inp.oninput = () => { state.r[k][i] = inp.value; changedSoon(); };
      row.appendChild(inp);
    });
    host.appendChild(row);
  }
}

/* ---------- controls ---------- */
function fillMetricSelect() {
  const sel = $('c-metric'); sel.textContent = '';
  const groups = {};
  for (const k in METRICS) (groups[METRICS[k].group] ||= []).push(k);
  for (const g in groups) {
    const og = MI.el('optgroup', { label: g });
    for (const k of groups[g]) og.appendChild(MI.el('option', { value: k }, METRICS[k].label));
    sel.appendChild(og);
  }
  sel.value = state.metric;
  sel.onchange = () => { state.metric = sel.value; changed(); };
}

function periodOptions() {
  const latest = OPT.latestComplete, first = (OPT.months && OPT.months.first) || '2018-01';
  const out = [];
  if (state.grain === 'month' || state.grain === 'quarter') {
    for (let m = first; m <= latest; m = MI.shiftMonth(m, 1)) {
      if (state.grain === 'quarter' && ((+m.slice(5)) % 3 !== 1 || MI.shiftMonth(m, 2) > latest)) continue;  // whole quarters only
      out.push([m, state.grain === 'quarter' ? 'Q' + Math.ceil(+m.slice(5) / 3) + ' ' + m.slice(0, 4) : MI.monthLabel(m)]);
    }
  } else if (state.grain === 'week') {
    const end = new Date(latest + '-28T00:00:00Z'); end.setUTCMonth(end.getUTCMonth() + 1, 0);
    let d = new Date(end.getTime() - ((end.getUTCDay() + 6) % 7) * 864e5);
    for (let i = 0; i < 160; i++) { const s = d.toISOString().slice(0, 10); out.unshift([s, 'Week of ' + MI.monthLabel(s)]); d = new Date(d.getTime() - 7 * 864e5); }
  } else {
    for (let y = +first.slice(0, 4); y <= +latest.slice(0, 4); y++) {
      if (state.grain === 'year' && y === +latest.slice(0, 4) && !latest.endsWith('-12')) continue;
      out.push([String(y), state.grain === 'ytd' ? y + ' YTD' : String(y)]);
    }
  }
  return out;
}
function fillRange() {
  const opts = periodOptions();
  const n = DEFAULT_RANGE[state.grain];
  if (!state.to || !opts.some(o => o[0] === state.to)) state.to = opts[opts.length - 1][0];
  if (!state.from || !opts.some(o => o[0] === state.from)) state.from = opts[Math.max(0, opts.length - n)][0];
  for (const [id, key] of [['c-from', 'from'], ['c-to', 'to']]) {
    const sel = $(id); sel.textContent = '';
    for (const [v, l] of opts) sel.appendChild(MI.el('option', { value: v }, l));
    sel.value = state[key];
    sel.onchange = () => { state[key] = sel.value; if (state.from > state.to) { const t = state.from; state.from = state.to; state.to = t; fillRange(); } changed(); };
  }
}
function fillBreakout() {
  const sel = $('c-breakout'); sel.textContent = '';
  for (const k in LISTS.breakouts) {
    if (k === 'price') continue;  // that's the distribution view
    if (k === 'area' && !LISTS.areas.length) continue;
    sel.appendChild(MI.el('option', { value: k }, LISTS.breakouts[k].label));
  }
  if (!LISTS.breakouts[state.breakout]) state.breakout = 'none';
  sel.value = state.breakout;
  sel.onchange = () => { state.breakout = sel.value; if (state.view === 'compare' && state.breakout === 'none') state.view = 'trend'; renderControls(); changed(); };
}
function renderControls() {
  segGroup($('c-view'), VIEWS, 'view');
  const yoy = state.view === 'yoy';
  document.querySelectorAll('.not-yoy').forEach(e => { e.hidden = yoy; });
  $('f-window').hidden = !yoy; $('yoy').hidden = !yoy;
  segGroup($('c-window'), WINDOWS, 'window');
  segGroup($('c-grain'), GRAINS, 'grain');
  $('c-breakout').value = state.breakout;
  $('c-breakout').disabled = state.view === 'dist';
  $('c-rate').checked = state.rate;
  $('c-rate').disabled = state.view !== 'trend';
}
$('c-rate').onchange = () => { state.rate = $('c-rate').checked; changed(); };
$('c-cmp').value = state.cmp; $('c-ly').checked = state.ly;
$('c-cmp').onchange = () => { state.cmp = $('c-cmp').value; syncUrl(); if (last) draw(last); };
$('c-ly').onchange = () => { state.ly = $('c-ly').checked; syncUrl(); if (last) draw(last); };

function renderFilters() {
  chipGroup($('f-type'), Object.entries(LISTS.types).filter(([k]) => k !== 'all' && k !== 'other'), 'type');
  chipGroup($('f-subtype'), LISTS.subtypes.map(s => [s, s.replace('Single Family Residence', 'Single family').replace('Manufactured Home', 'Manufactured')]), 'subtype');
  chipGroup($('f-county'), [['Lee', 'Lee'], ['Collier', 'Collier'], ['Hendry', 'Hendry']], 'county');
  picker($('f-city'), LISTS.cities, 'city', 'Search cities');
  picker($('f-zip'), LISTS.zips, 'zip', 'Search ZIP codes');
  if (LISTS.areas.length) { $('fg-area').hidden = false; picker($('f-mlsarea'), LISTS.areas, 'mlsarea', 'Search MLS areas'); }
  chipGroup($('f-water'), [['gulf', 'Gulf access'], ['nogulf', 'Waterfront, no Gulf'], ['none', 'Not waterfront']], 'water');
  chipGroup($('f-newcon'), [['yes', 'Yes'], ['no', 'No']], 'newcon', true);
  chipGroup($('f-pool'), [['yes', 'Yes'], ['no', 'No']], 'pool', true);
  subChips(); ranges();
}
$('f-reset').onclick = () => {
  for (const k of LIST_KEYS) state.f[k] = [];
  for (const [k] of RANGES) state.r[k] = ['', ''];
  renderFilters(); changed();
};

/* ---------- loading and drawing ---------- */
let soon = null;
function changedSoon() { clearTimeout(soon); soon = setTimeout(changed, 450); }
async function changed() {
  syncUrl();
  const id = ++reqId;
  if (state.view === 'yoy') {
    $('ex-title').textContent = 'Year vs year';
    $('yoy').style.opacity = '.45';
    const p = params(); ['metric', 'view', 'grain', 'from', 'to', 'breakout', 'rate', 'cmp', 'ly'].forEach(k => p.delete(k));
    try {
      const d = await MI.api('yoy?' + p.toString());
      if (id !== reqId) return;
      lastYoy = d; drawYoy(d);
      if (!window._yoyRo) { let wasV = $('funnel').clientWidth < 560; window._yoyRo = new ResizeObserver(() => { const v = $('funnel').clientWidth < 560; if (v !== wasV && lastYoy && state.view === 'yoy') { wasV = v; drawYoy(lastYoy); } }); window._yoyRo.observe($('funnel')); }
    } catch (e) { if (id === reqId) $('yoy-sub').textContent = 'Could not load: ' + e.message; }
    finally { if (id === reqId) $('yoy').style.opacity = ''; }
    return;
  }
  const m = METRICS[state.metric];
  $('ex-title').textContent = m.label;
  $('chart').style.opacity = '.45';
  const extra = { metrics: state.metric + (state.rate && state.view === 'trend' && state.metric !== 'mortgage_rate' ? ',mortgage_rate' : '') };
  const p = params(extra);
  p.delete('view'); p.delete('rate'); p.delete('metric'); p.delete('cmp'); p.delete('ly');
  if (state.view === 'dist') p.set('breakout', 'price');
  // one extra year in front, for "same period last year" and "previous period"
  p.set('from', yearBefore(state.view === 'trend' ? state.from : state.to));
  try {
    const r = await MI.api('query?' + p.toString());
    if (id !== reqId) return;
    last = r; draw(r);
  } catch (e) {
    if (id !== reqId) return;
    $('chart').textContent = ''; $('chart').appendChild(MI.el('p', { class: 'muted' }, 'Could not load: ' + e.message));
  } finally { if (id === reqId) $('chart').style.opacity = ''; }
}

function seriesOf(r) {
  return r.groups.map((g, i) => ({ name: g.label, key: g.key, color: COLORS[i % COLORS.length], values: r.values[g.key][state.metric] }));
}

/* The query starts a year early. full = everything fetched; r = only the periods on screen. */
const PER_YEAR = { month: 12, quarter: 4, week: 52, ytd: 1, year: 1 };
function yearBefore(v) {
  if (state.grain === 'week') { const d = new Date(v + 'T00:00:00Z'); d.setUTCDate(d.getUTCDate() - 364); return d.toISOString().slice(0, 10); }
  if (state.grain === 'month' || state.grain === 'quarter') return MI.shiftMonth(v, -12);
  return String(+String(v).slice(0, 4) - 1);
}
function visible(full) {
  const off = Math.min(PER_YEAR[state.grain], full.periods.length - 1);
  const keep = state.view === 'trend' ? off : full.periods.length - 1;
  const values = {};
  for (const g in full.values) { values[g] = {}; for (const k in full.values[g]) values[g][k] = full.values[g][k].slice(keep); }
  return { r: { ...full, periods: full.periods.slice(keep), values }, keep };
}
const cmpStep = () => state.cmp === 'year' ? PER_YEAR[state.grain] : 1;
function changeOf(cur, prev, f) {
  if (cur == null || prev == null) return null;
  if (f === 'pct1' || f === 'pct2raw') { const d = (cur - prev) * (f === 'pct1' ? 100 : 1); return { up: d >= 0, zero: Math.abs(d) < 0.05, text: (d >= 0 ? '+' : '−') + Math.abs(d).toFixed(1) + ' pts' }; }
  if (!prev) return null;
  const c = (cur - prev) / Math.abs(prev) * 100;
  return { up: c >= 0, zero: Math.abs(c) < 0.05, text: (c >= 0 ? '↑ ' : '↓ ') + Math.abs(c).toFixed(1) + '%' };
}
function cmpBox(ch, label, good) {
  const box = MI.el('div', { class: 'hl-cmp' });
  const pill = MI.el('span', { class: 'pill' }, ch ? ch.text : '—');
  const tone = !ch || ch.zero ? 'var(--mi-muted)' : toneOf(ch.up, good);
  pill.style.color = tone; pill.style.background = 'color-mix(in srgb, ' + tone + ' 12%, transparent)';
  box.appendChild(pill); box.appendChild(MI.el('span', {}, label));
  return box;
}
function headline(full) {
  const hl = $('hl'); hl.textContent = '';
  const m = METRICS[state.metric];
  if (full.groups.length !== 1) {
    hl.appendChild(MI.el('p', { class: 'hl-note' }, 'Broken out by group: each group\'s change vs ' + (state.cmp === 'year' ? 'the same period last year' : 'the previous period') + ' is in the table below.'));
    hl.onclick = null; hl.style.cursor = 'default'; hl.title = '';
    return;
  }
  const g = full.groups[0].key, vals = full.values[g][state.metric], fi = full.periods.length - 1;
  const p = full.periods[fi], cur = vals[fi];
  const main = MI.el('div', { class: 'hl-main' });
  main.appendChild(MI.el('small', {}, p.label + ' · ' + m.label));
  main.appendChild(MI.el('b', {}, MI.fmt(cur, m.format)));
  hl.appendChild(main);
  const order = state.cmp === 'year' ? [PER_YEAR[state.grain], 1] : [1, PER_YEAR[state.grain]];
  [...new Set(order)].forEach(st => {
    const j = fi - st; if (j < 0) return;
    hl.appendChild(cmpBox(changeOf(cur, vals[j], m.format), 'vs ' + full.periods[j].label + ' (' + MI.fmt(vals[j], m.format) + ')', m.good));
  });
  hl.style.cursor = 'pointer'; hl.title = 'See the listings behind ' + p.label;
  hl.onclick = () => openDrill(full, fi, seriesOf(full)[0], 'none');
}

function draw(full) {
  const vis = visible(full), r = vis.r, keep = vis.keep;
  headline(full);
  const fser = seriesOf(full), step = cmpStep();
  const m = METRICS[state.metric];
  const per = r.periods;
  const span = per.length > 1 ? per[0].label + ' – ' + per[per.length - 1].label : per[0].label;
  $('ex-sub').textContent = titleFirst(r.summary) + ' · ' + span;
  const ser = seriesOf(r);
  const legend = $('legend'); legend.textContent = '';
  const showLegend = state.view === 'trend' && (ser.length > 1 || state.rate);
  if (showLegend) for (const s of ser) { const it = MI.el('span'); const sw = MI.el('i'); sw.style.background = s.color; it.appendChild(sw); it.appendChild(document.createTextNode(s.name)); legend.appendChild(it); }
  let note = '';
  if (r.skipped && r.skipped.length && METRICS[state.metric].group !== 'Sales') note = 'This breakout describes a sale, so it only splits sold-home metrics. Pick a sales metric or another breakout.';

  if (state.view === 'trend') {
    $('chart-h').textContent = 'Trend';
    const rate = state.rate && state.metric !== 'mortgage_rate' ? Object.values(r.values)[0]?.mortgage_rate : null;
    if (state.rate && rate) { const it = MI.el('span'); const sw = MI.el('i', { class: 'dash' }); sw.style.borderColor = RATE_COLOR; it.appendChild(sw); it.appendChild(document.createTextNode('30-yr mortgage rate (right axis)')); legend.appendChild(it); }
    const lines = ser.map(s => ({ ...s, width: ser.length > 4 ? 1.75 : 2.25, area: ser.length === 1 }));
    if (state.ly && ser.length === 1) {
      const cname = state.cmp === 'year' ? 'Same period last year' : 'Previous period';
      lines.push({ name: cname, values: per.map((_, i) => { const j = keep + i - step; return j >= 0 ? fser[0].values[j] : null; }), color: 'var(--mi-muted)', dash: true, width: 1.5 });
      if (!showLegend) { const it = MI.el('span'); const sw = MI.el('i'); sw.style.background = COLORS[0]; it.appendChild(sw); it.appendChild(document.createTextNode(m.label)); legend.appendChild(it); }
      const it = MI.el('span'); const sw = MI.el('i', { class: 'dash' }); sw.style.borderColor = 'var(--mi-muted)'; it.appendChild(sw); it.appendChild(document.createTextNode(cname)); legend.appendChild(it);
    }
    MI.lineChart($('chart'), { periods: per.map(p => p.id), labels: state.grain === 'month' || state.grain === 'week' ? null : per.map(p => p.label), series: lines, format: m.format, height: 340, label: m.label,
      overlay: rate ? { name: '30-yr rate', values: rate, format: 'pct2raw', color: RATE_COLOR } : null,
      onClick: (i, k) => { if (k < ser.length) openDrill(r, i, ser[k]); else if (keep + i - step >= 0) openDrill(full, keep + i - step, fser[0]); } });
  } else {
    const isDist = state.view === 'dist';
    $('chart-h').textContent = isDist ? 'Price distribution · ' + per[per.length - 1].label : 'Comparison · ' + per[per.length - 1].label;
    if (!isDist && state.breakout === 'none') note = 'Choose a breakout to compare groups side by side.';
    const i = per.length - 1, fi = full.periods.length - 1, pi = fi - step;
    const bars = [{ name: per[i].label, color: 'var(--mi-accent)', values: ser.map(s => s.values[i]) }];
    if (state.ly && pi >= 0) {
      bars.push({ name: full.periods[pi].label, color: 'color-mix(in srgb, var(--mi-muted) 45%, transparent)', values: fser.map(s => s.values[pi]) });
      legend.textContent = '';
      for (const b of bars) { const it = MI.el('span'); const sw = MI.el('i'); sw.style.background = b.color; it.appendChild(sw); it.appendChild(document.createTextNode(b.name)); legend.appendChild(it); }
    }
    MI.barChart($('chart'), { labels: ser.map(s => s.name), series: bars, format: m.format, height: 340, label: m.label,
      onClick: (j, k) => k ? openDrill(full, pi, fser[j], isDist ? 'price' : state.breakout) : openDrill(r, i, ser[j], isDist ? 'price' : state.breakout) });
  }
  $('chart-note').textContent = note;
  const how = $('how'); how.textContent = '';
  how.appendChild(MI.el('b', {}, m.label + ': ')); how.appendChild(document.createTextNode(m.how));
  table(r, ser, full, keep);
}
const titleFirst = s => s ? s[0].toUpperCase() + s.slice(1) : '';

function rows(r, ser, full, keep) {
  const m = METRICS[state.metric];
  const step = cmpStep(), fser = seriesOf(full);
  const cmpHead = state.cmp === 'year' ? 'Same period last year' : 'Previous period';
  if (state.view !== 'trend') {
    const i = r.periods.length - 1, pi = full.periods.length - 1 - step;
    const head = [state.view === 'dist' ? 'Price range' : (LISTS.breakouts[state.breakout] || {}).label || 'Group', r.periods[i].label];
    if (pi < 0) return { head, body: ser.map(s => [s.name, s.values[i]]), fmt: [null, m.format] };
    head.push(full.periods[pi].label, 'Change');
    return { head, body: ser.map((s, j) => { const pv = fser[j].values[pi], c = changeOf(s.values[i], pv, m.format); return [s.name, s.values[i], pv, c ? c.text : '—']; }), fmt: [null, m.format, m.format, 'raw'] };
  }
  if (ser.length === 1) {
    const head = ['Period', m.label, cmpHead, 'Change'];
    const body = r.periods.map((p, i) => { const j = keep + i - step, pv = j >= 0 ? fser[0].values[j] : null, c = changeOf(ser[0].values[i], pv, m.format); return [p.label, ser[0].values[i], pv, c ? c.text : '—']; });
    const rate = state.rate ? Object.values(r.values)[0]?.mortgage_rate : null;
    if (rate) { head.push('30-yr rate'); body.forEach((b, i) => b.push(rate[i])); }
    return { head, body, fmt: [null, m.format, m.format, 'raw', ...(rate ? ['pct2raw'] : [])] };
  }
  const rate = state.rate ? Object.values(r.values)[0]?.mortgage_rate : null;
  const head = ['Period', ...ser.map(s => ser.length > 1 ? s.name : m.label), ...(rate ? ['30-yr rate'] : [])];
  const body = r.periods.map((p, i) => [p.label, ...ser.map(s => s.values[i]), ...(rate ? [rate[i]] : [])]);
  return { head, body, fmt: [null, ...ser.map(() => m.format), ...(rate ? ['pct2raw'] : [])] };
}
function table(r, ser, full, keep) {
  const t = $('tbl'); t.textContent = '';
  const { head, body, fmt } = rows(r, ser, full, keep);
  const th = MI.el('thead'), tr = MI.el('tr');
  head.forEach(h => tr.appendChild(MI.el('th', {}, h))); th.appendChild(tr); t.appendChild(th);
  const tb = MI.el('tbody');
  for (const row of body.slice().reverse()) {
    const tr2 = MI.el('tr');
    row.forEach((v, j) => tr2.appendChild(MI.el('td', {}, j === 0 || fmt[j] === 'raw' ? v : MI.fmt(v, fmt[j]))));
    tb.appendChild(tr2);
  }
  t.appendChild(tb);
}

/* ---------- actions ---------- */
function fileName(ext) {
  return ('market-' + state.metric + '-' + (last ? last.periods[last.periods.length - 1].id : '')).replace(/[^a-z0-9-]+/gi, '-') + '.' + ext;
}
function save(blob, name) {
  const a = MI.el('a', { href: URL.createObjectURL(blob), download: name });
  document.body.appendChild(a); a.click(); a.remove(); setTimeout(() => URL.revokeObjectURL(a.href), 2000);
}
$('act-csv').onclick = () => {
  if (!last) return;
  const v = visible(last); const { head, body } = rows(v.r, seriesOf(v.r), last, v.keep);
  const cell = v => { const s = v == null ? '' : String(v); return /[",\n]/.test(s) ? '"' + s.replace(/"/g, '""') + '"' : s; };
  const lines = [head, ...body].map(r => r.map(cell).join(','));
  lines.push('', cell(titleFirst(last.summary)), cell(SOURCE));
  save(new Blob([lines.join('\n')], { type: 'text/csv' }), fileName('csv'));
};
$('act-png').onclick = async () => {
  const svg = $('chart').querySelector('svg');
  if (!svg) return;
  try {
    const blob = await MI.chartPng(svg, $('ex-title').textContent + ' · ' + $('ex-sub').textContent, SOURCE);
    save(blob, fileName('png'));
  } catch (e) { toast('Could not make the image'); }
};
$('act-link').onclick = async () => { try { await navigator.clipboard.writeText(location.href); toast('Link copied'); } catch { toast('Copy the address bar to share'); } };
$('act-print').onclick = () => window.print();

/* ---------- year vs year ---------- */
let lastYoy = null;
const SVGNS = 'http://www.w3.org/2000/svg';
const sv = (tag, attrs, text) => { const n = document.createElementNS(SVGNS, tag); for (const k in attrs) n.setAttribute(k, attrs[k]); if (text != null) n.textContent = text; return n; };
const pctChange = (cur, prev) => cur == null || !prev ? null : (cur - prev) / Math.abs(prev);
function deltaText(cur, prev, f) {
  if (cur == null || prev == null) return null;
  if (f === 'pct1') { const d = (cur - prev) * 100; return { up: d >= 0, text: Math.abs(d).toFixed(1) + ' pts vs last year' }; }
  const c = pctChange(cur, prev); if (c == null) return null;
  return { up: c >= 0, text: Math.abs(c * 100).toFixed(1) + '% vs last year' };
}
function toneOf(up, good) { return !good ? 'var(--mi-muted)' : (up === (good === 'up') ? 'var(--mi-good)' : 'var(--mi-bad)'); }
const yoyPeriod = d => ({ periods: [{ a: d.cur.a, b: d.cur.b, label: d.cur.label }] });

function drawYoy(d) {
  $('ex-sub').textContent = titleFirst(d.summary) + ' · ' + d.cur.label + ' vs ' + d.prev.label;
  $('yoy-h').textContent = d.windowLabel + ': ' + d.cur.label + ' vs ' + d.prev.label;
  $('yoy-sub').textContent = 'Circles are sized by count. Rates between them compare counts in the same window (for example, contracts written ÷ new listings), not the same homes moving through.';
  const v = d.values;
  const cash = k => v.units_sold[k] != null && v.pct_cash[k] != null ? Math.round(v.units_sold[k] * v.pct_cash[k]) : null;
  const steps = [
    { label: 'New listings', metric: 'new_listings', cur: v.new_listings.cur, prev: v.new_listings.prev, color: '#0b63e5', good: null },
    { label: 'Under contract', metric: 'new_contracts', cur: v.new_contracts.cur, prev: v.new_contracts.prev, color: '#1d7a6b', good: 'up', rate: 'Contract rate' },
    { label: 'Sold', metric: 'units_sold', cur: v.units_sold.cur, prev: v.units_sold.prev, color: '#7a3fd1', good: 'up', rate: 'Close rate' },
    { label: 'Cash sales', metric: 'units_sold', breakout: 'cash', group: 'cash', cur: cash('cur'), prev: cash('prev'), color: '#d9541e', good: null, rate: 'Cash share' },
  ];
  // funnel geometry: left to right like a funnel on wide screens, stacked on phones
  const vertical = $('funnel').clientWidth < 560;
  const max = Math.max(...steps.map(x => x.cur || 0), 1);
  let W, H;
  if (!vertical) {
    W = 1000; H = 300; const cy = 128, GAP = 118;
    steps.forEach(x => { x.r = 52 + 60 * Math.sqrt((x.cur || 0) / max); });
    const fit = Math.min(1, (W - 24 - GAP * (steps.length - 1)) / steps.reduce((a, x) => a + 2 * x.r, 0));
    steps.forEach(x => { x.r *= fit; });
    const gap = (W - 24 - steps.reduce((a, x) => a + 2 * x.r, 0)) / (steps.length - 1);
    let x0 = 12;
    steps.forEach((x, i) => {
      x.cx = x0 + x.r; x.cy = cy; x0 += 2 * x.r + gap;
      x.dx = Math.min(Math.max(x.cx, 92), W - 92); x.dy = cy + x.r + 32; x.anchor = 'middle';
      if (i) { const p = steps[i - 1]; x.rx = (p.cx + p.r + x.cx - x.r) / 2; x.ry = cy; }
    });
  } else {
    W = 400; const cx = 118, GAP = 64;
    steps.forEach(x => { x.r = 56 + 44 * Math.sqrt((x.cur || 0) / max); });
    let y0 = 8;
    steps.forEach((x, i) => {
      if (i) { x.rx = cx; x.ry = y0 + GAP / 2 - 12; y0 += GAP; }
      x.cx = cx; x.cy = y0 + x.r; y0 += 2 * x.r;
      x.dx = cx + x.r + 18; x.dy = x.cy + 6; x.anchor = 'start';
    });
    H = y0 + 8;
  }
  const svg = sv('svg', { viewBox: '0 0 ' + W + ' ' + H, role: 'img', 'aria-label': 'Listings funnel, this year vs last year' });
  const defs = sv('defs', {}), grad = sv('linearGradient', vertical ? { id: 'fg', x1: '0', x2: '0', y1: '0', y2: '1' } : { id: 'fg', x1: '0', x2: '1', y1: '0', y2: '0' });
  grad.appendChild(sv('stop', { offset: '0', 'stop-color': '#0b63e5', 'stop-opacity': '.10' }));
  grad.appendChild(sv('stop', { offset: '1', 'stop-color': '#d9541e', 'stop-opacity': '.10' }));
  defs.appendChild(grad); svg.appendChild(defs);
  const f = steps[0], l = steps[steps.length - 1];
  svg.appendChild(sv('path', { d: vertical
    ? 'M' + (f.cx - f.r) + ' ' + f.cy + ' L' + (l.cx - l.r) + ' ' + l.cy + ' L' + (l.cx + l.r) + ' ' + l.cy + ' L' + (f.cx + f.r) + ' ' + f.cy + ' Z'
    : 'M' + f.cx + ' ' + (f.cy - f.r) + ' L' + l.cx + ' ' + (l.cy - l.r) + ' L' + l.cx + ' ' + (l.cy + l.r) + ' L' + f.cx + ' ' + (f.cy + f.r) + ' Z', fill: 'url(#fg)' }));
  steps.forEach((x, i) => {
    if (i > 0) {
      const p = steps[i - 1];
      const rate = i === 3 ? v.pct_cash.cur : p.cur ? x.cur / p.cur : null;
      const rateTxt = rate == null ? '—' : (rate * 100).toFixed(1) + '%';
      if (vertical) {
        svg.appendChild(sv('text', { x: x.rx + 24, y: x.ry + 18, 'text-anchor': 'start', fill: 'var(--mi-muted)', 'font-size': 16 }, x.rate + ' '));
        svg.appendChild(sv('text', { x: x.rx + 140, y: x.ry + 18, 'text-anchor': 'start', fill: 'var(--mi-text)', 'font-size': 17, 'font-weight': 700 }, rateTxt));
        svg.appendChild(sv('path', { d: 'M' + x.rx + ' ' + (x.ry) + ' V' + (x.ry + 28) + ' m-5 -7 l5 7 l5 -7', fill: 'none', stroke: 'var(--mi-muted)', 'stroke-width': 1.5, opacity: '.6' }));
      } else {
        svg.appendChild(sv('path', { d: 'M' + (x.rx - 34) + ' ' + (x.ry - 30) + ' H' + (x.rx + 30) + ' m-7 -5 l7 5 l-7 5', fill: 'none', stroke: 'var(--mi-muted)', 'stroke-width': 1.5, opacity: '.6' }));
        svg.appendChild(sv('text', { x: x.rx, y: x.ry - 2, 'text-anchor': 'middle', fill: 'var(--mi-muted)', 'font-size': 17 }, x.rate));
        svg.appendChild(sv('text', { x: x.rx, y: x.ry + 23, 'text-anchor': 'middle', fill: 'var(--mi-text)', 'font-size': 20, 'font-weight': 700 }, rateTxt));
      }
    }
    const cy = x.cy;
    const g = sv('g', { class: 'fc', tabindex: '0', role: 'button', 'aria-label': x.label + ' ' + MI.fmt(x.cur, 'int') + ', see listings' });
    const sw = Math.max(9, x.r * 0.12);
    g.appendChild(sv('circle', { cx: x.cx, cy, r: x.r - sw / 2, fill: 'var(--mi-surface)', stroke: x.color, 'stroke-width': sw, class: 'ring' }));
    const k = Math.max(0.78, x.r / 100);
    g.appendChild(sv('text', { x: x.cx, y: cy - 18 * k, 'text-anchor': 'middle', fill: 'var(--mi-text)', 'font-size': 17 * k }, x.label));
    g.appendChild(sv('text', { x: x.cx, y: cy + 16 * k, 'text-anchor': 'middle', fill: 'var(--mi-text)', 'font-size': 33 * k, 'font-weight': 800 }, MI.fmt(x.cur, 'int')));
    g.appendChild(sv('text', { x: x.cx, y: cy + 40 * k, 'text-anchor': 'middle', fill: 'var(--mi-muted)', 'font-size': 13.5 * k }, 'Last year ' + MI.fmt(x.prev, 'int')));
    const dt = deltaText(x.cur, x.prev, 'int');
    if (dt) {
      const t = sv('text', { x: x.dx, y: x.dy, 'text-anchor': x.anchor, 'font-size': vertical ? 15.5 : 17, fill: 'var(--mi-text)' });
      t.appendChild(sv('tspan', { fill: toneOf(dt.up, x.good), 'font-weight': 700 }, (dt.up ? '↑ ' : '↓ ')));
      if (vertical) { t.appendChild(sv('tspan', {}, dt.text.replace(' vs last year', ''))); t.appendChild(sv('tspan', { x: x.dx, dy: 19, fill: 'var(--mi-muted)' }, 'vs last year')); }
      else t.appendChild(sv('tspan', {}, dt.text));
      g.appendChild(t);
    }
    const open = () => openDrill(yoyPeriod(d), 0, { key: x.group || 'all', name: x.label, values: [x.cur] }, x.breakout || 'none', x.metric);
    g.addEventListener('click', open);
    g.addEventListener('keydown', e => { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); open(); } });
    svg.appendChild(g);
  });
  $('funnel').textContent = ''; $('funnel').appendChild(svg);

  // rings
  const rings = [
    ['median_sold_price', '#0b63e5'], ['median_days_to_contract', '#1d7a6b'], ['avg_sale_to_orig', '#7a3fd1'], ['months_supply', '#d9541e'],
  ];
  const host = $('rings'); host.textContent = '';
  for (const [k, color] of rings) {
    const m = METRICS[k], cur = v[k].cur, prev = v[k].prev;
    const b = MI.el('button', { type: 'button', class: 'rcard', 'aria-label': m.label + ', see listings' });
    const ring = MI.el('div', { class: 'ring' }); ring.style.borderColor = color;
    const short = cur == null ? '—' : k === 'median_days_to_contract' ? Math.round(cur) + 'd' : m.format === 'usd' ? (cur >= 1e6 ? '$' + (cur / 1e6).toFixed(2) + 'M' : '$' + Math.round(cur / 1000) + 'K') : MI.fmt(cur, m.format);
    ring.appendChild(MI.el('b', {}, short));
    const lab = MI.el('div', { class: 'rl' });
    lab.appendChild(MI.el('strong', {}, m.label));
    const dt = deltaText(cur, prev, m.format);
    if (dt) { const pill = MI.el('span', { class: 'pill-d' }, (dt.up ? '↑ ' : '↓ ') + dt.text); pill.style.color = toneOf(dt.up, m.good); lab.appendChild(pill); }
    lab.appendChild(MI.el('span', {}, 'Last year: ' + MI.fmt(prev, m.format)));
    b.appendChild(ring); b.appendChild(lab);
    b.onclick = () => openDrill(yoyPeriod(d), 0, { key: 'all', name: m.label, values: [cur] }, 'none', k);
    host.appendChild(b);
  }

  // weekly and cumulative charts, this year solid vs last year dashed
  const ch = $('yoy-charts'); ch.textContent = '';
  const days = Math.round((Date.parse(d.cur.b) - Date.parse(d.cur.a)) / 864e5) + 1;
  const weekDate = (start, i) => new Date(Date.parse(start + 'T00:00:00Z') + i * 7 * 864e5).toISOString().slice(0, 10);
  const cum = a => { let t = 0; return a.map(x => (t += x)); };
  for (const [k, name, color] of [['new_listings', 'new listings', '#0b63e5'], ['new_contracts', 'new contracts', '#1d7a6b'], ['units_sold', 'sales', '#7a3fd1']]) {
    const w = d.weekly[k];
    const full = days % 7 ? w.cur.length - 1 : w.cur.length;   // a short last week would look like a drop
    for (const kind of ['weekly', 'cumulative']) {
      const card = MI.el('section', { class: 'card' });
      card.appendChild(MI.el('h3', {}, (kind === 'weekly' ? 'Weekly ' : 'Cumulative ') + name + ' vs last year'));
      const box = MI.el('div'); card.appendChild(box);
      const leg = MI.el('div', { class: 'legend' });
      [[d.cur.label, false], [d.prev.label, true]].forEach(([l, dash]) => { const it = MI.el('span'); const sw = MI.el('i', dash ? { class: 'dash' } : {}); if (dash) sw.style.borderColor = color; else sw.style.background = color; it.appendChild(sw); it.appendChild(document.createTextNode(l)); leg.appendChild(it); });
      card.appendChild(leg);
      ch.appendChild(card);
      const cur = kind === 'weekly' ? w.cur.slice(0, full) : cum(w.cur), prev = kind === 'weekly' ? w.prev.slice(0, full) : cum(w.prev);
      const periods = cur.map((_, i) => weekDate(d.cur.a, i));
      MI.lineChart(box, { periods, series: [{ name: d.cur.label, values: cur, color }, { name: d.prev.label, values: prev, color, dash: true, width: 2 }], format: 'int', height: 230, label: name, zeroBase: true,
        onClick: (i, s) => {
          const base = s === 0 ? d.cur : d.prev;
          const a = kind === 'weekly' ? weekDate(base.a, i) : base.a;
          let b = weekDate(base.a, i + 1); b = new Date(Date.parse(b + 'T00:00:00Z') - 864e5).toISOString().slice(0, 10);
          if (b > base.b) b = base.b;
          const label = (kind === 'weekly' ? 'Week of ' : 'Through ') + MI.monthLabel(kind === 'weekly' ? a : b) + (kind === 'weekly' ? '' : ' (from ' + MI.monthLabel(a) + ')');
          openDrill({ periods: [{ a, b, label }] }, 0, { key: 'all', name: '', values: [(s === 0 ? cur : prev)[i]] }, 'none', k);
        } });
    }
  }
}

/* ---------- listings behind a point (panel lives in drill.js) ---------- */
function openDrill(r, i, ser, breakoutKey, metricArg) {
  const mk = metricArg || state.metric, p = r.periods[i], bo = breakoutKey || state.breakout;
  const q = params({ metric: mk, a: p.a, b: p.b });
  ['view', 'rate', 'from', 'to', 'grain', 'breakout', 'window', 'cmp', 'ly'].forEach(k => q.delete(k));
  if (bo !== 'none') { q.set('breakout', bo); q.set('group', ser.key); }
  MI.drill.open({ q, metric: METRICS[mk], value: ser.values[i], period: p.label, group: bo !== 'none' ? ser.name : '' });
}

function defs() {
  const dl = $('defs');
  for (const k in METRICS) { dl.appendChild(MI.el('dt', {}, METRICS[k].label)); dl.appendChild(MI.el('dd', {}, METRICS[k].how)); }
}

(async () => {
  try {
    [OPT, LISTS] = await Promise.all([MI.api('options'), MI.api('lists')]);
  } catch (e) { $('ex-sub').textContent = 'Could not load: ' + e.message; return; }
  fillMetricSelect(); fillRange(); fillBreakout(); renderControls(); renderFilters(); defs();
  changed();
})();
`;
