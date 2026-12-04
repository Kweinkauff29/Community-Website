/**
 * market-insights/ui.js
 *
 * The Market Insights dashboard (members only). The server renders the frame and the member's branding for the
 * printed report; the browser loads numbers from /api/market/* and keeps the selection in the URL so every view
 * can be shared with another member. Printing gives a one-page report with the member's branding.
 */

import { CLIENT_LIB, esc, scriptJson, icon, METRIC_ICONS } from './client.js';
import { renderShell } from './shell.js';
import { DRILL_HTML, DRILL_CSS, DRILL_JS } from './drill.js';

const HEADLINE = ['median_sold_price', 'units_sold', 'active_inventory', 'months_supply', 'median_days_to_contract', 'avg_sale_to_list', 'new_listings', 'pct_cash'];

/** Print-only header and footer with the member's branding and export settings. */
function printBrand(me) {
    if (!me) return { top: '', bottom: '' };
    const b = me.brand, x = me.export;
    const name = b.display_name || me.member.name || '';
    const contact = [x.showPhone && b.phone, x.showEmail && b.email, x.showWebsite && b.website && b.website.replace(/^https:\/\//, '').replace(/\/$/, ''), x.showLicense && b.license && 'Lic. ' + b.license].filter(Boolean);
    const top = `<div class="pr-top">
      ${x.showPhoto && b.photo ? `<img class="pr-photo" src="${esc(b.photo)}" alt="">` : ''}
      <div class="pr-who"><b>${esc(name)}</b><span>${esc([b.title, b.brokerage].filter(Boolean).join(' · '))}</span><span>${esc(contact.join('  ·  '))}</span></div>
      ${x.showLogo && b.logo ? `<img class="pr-logo" src="${esc(b.logo)}" alt="">` : ''}
    </div>`;
    const bottom = `<div class="pr-bottom">${x.disclaimer ? `<p>${esc(x.disclaimer)}</p>` : ''}</div>`;
    return { top, bottom };
}

export function renderPage({ member, me, hubUrl } = {}) {
    const pr = printBrand(me);
    const brandColor = me?.brand?.primary_color || null;
    const body = `
<main class="wrap dash">
  ${pr.top}
  <section class="ph">
    <div class="ph-l">
      <p class="eyebrow" id="hero-eyebrow">Market report</p>
      <h1 id="hero-title">Southwest Florida housing market</h1>
      <p class="hero-sub" id="hero-sub">Loading the latest numbers…</p>
    </div>
    <div class="ph-r no-print">
      <button class="btn ghost" id="act-share" type="button">${icon('link')}Copy link</button>
      <button class="btn ghost" id="act-embed" type="button">${icon('code')}Embed</button>
      <a class="btn ghost" id="act-flyer" href="/flyers">${icon('image')}Make a flyer</a>
      <button class="btn" id="act-print" type="button">${icon('download')}Download report</button>
    </div>
  </section>

  <section class="card filters no-print" aria-label="Filters">
    <label class="f f-area"><span>Area</span><select id="f-area"></select></label>
    <label class="f"><span>Month</span><select id="f-period"></select></label>
    <div class="f"><span>Home type</span><div class="chips" id="f-type" role="radiogroup" aria-label="Home type"></div></div>
    <div class="f"><span>Price</span><div class="chips" id="f-band" role="radiogroup" aria-label="Price range"></div></div>
  </section>

  <section class="kpis" id="kpis" aria-label="Headline numbers"></section>

  <section class="card">
    <div class="card-h">
      <div>
        <h2 id="chart-title">Median sale price</h2>
        <p class="muted" id="chart-how"></p>
      </div>
      <div class="card-tools no-print">
        <select id="c-metric" aria-label="Metric"></select>
        <div class="seg" id="c-range" role="radiogroup" aria-label="Time range"></div>
      </div>
    </div>
    <div class="card-sub no-print">
      <label class="tog"><input type="checkbox" id="c-yoy" checked><span></span>Compare with the year before</label>
      <label class="tog" title="Averages each month with the two before it, which steadies small areas"><input type="checkbox" id="c-smooth"><span></span>3-month average</label>
    </div>
    <div id="main-chart"></div>
    <div class="legend" id="main-legend"></div>
  </section>

  <div class="two">
    <section class="card">
      <div class="card-h">
        <div><h2>Compare areas</h2><p class="muted" id="cmp-sub">Same metric, up to four other areas</p></div>
        <div class="card-tools no-print"><select id="cmp-add" aria-label="Add an area"></select></div>
      </div>
      <div class="pills" id="cmp-pills"></div>
      <div id="cmp-chart"></div>
    </section>
    <section class="card">
      <div class="card-h">
        <div><h2 id="rank-title">Where it's highest</h2><p class="muted" id="rank-sub"></p></div>
        <div class="card-tools no-print"><div class="seg" id="rank-kind" role="radiogroup" aria-label="Rank by"></div></div>
      </div>
      <div class="rank" id="rank"></div>
    </section>
  </div>

  <section class="card">
    <div class="card-h">
      <div><h2>Every number</h2><p class="muted" id="tbl-sub"></p></div>
      <div class="card-tools no-print"><button class="btn ghost" id="act-csv" type="button">${icon('download')}CSV</button></div>
    </div>
    <div class="tbl-wrap"><table class="tbl" id="tbl"></table></div>
  </section>

  <footer class="foot">
    <p id="source"></p>
    ${pr.bottom}
  </footer>
</main>

<dialog id="dlg" class="dlg">
  <form method="dialog">
    <h3 id="dlg-title"></h3>
    <p class="muted" id="dlg-text"></p>
    <textarea id="dlg-code" readonly rows="4"></textarea>
    <div class="dlg-preview" id="dlg-preview"></div>
    <div class="dlg-actions"><button class="btn ghost" value="close">Close</button><button class="btn" id="dlg-copy" type="button">Copy code</button></div>
  </form>
</dialog>
${DRILL_HTML}`;
    const script = `
${CLIENT_LIB}
${DRILL_JS}
const ME = ${scriptJson(me ? { publicId: me.publicId, embedBranding: me.export.embedBranding } : null)};
const HEADLINE = ${scriptJson(HEADLINE)};
const ICON_SVG = ${scriptJson(Object.fromEntries(HEADLINE.map(k => [k, icon(METRIC_ICONS[k])])))};
${PAGE_JS_BODY}`;
    const printColor = brandColor ? `.pr-top{border-color:${brandColor}}.pr-top b{color:${brandColor}}` : '';
    return renderShell({ title: 'Market Insights · Coconut Coast REALTORS®', active: 'dashboard', member, hubUrl, body, script, css: PAGE_CSS + DRILL_CSS + printColor });
}

const PAGE_CSS = `
.dash { padding-bottom: 40px; }
.ph { display: flex; justify-content: space-between; align-items: flex-end; gap: 20px; flex-wrap: wrap; padding: 28px 0 18px; }
.ph-l { max-width: 760px; }
.ph-r { display: flex; gap: 8px; flex-wrap: wrap; }
.eyebrow { margin: 0; font-size: 13px; font-weight: 600; color: var(--mi-accent); }
h1 { margin: 6px 0 8px; font-size: clamp(26px, 3.2vw, 34px); font-weight: 800; letter-spacing: -.025em; line-height: 1.15; }
.hero-sub { margin: 0; color: var(--mi-muted); font-size: 15.5px; line-height: 1.55; }
.filters { display: flex; flex-wrap: wrap; gap: 16px 24px; align-items: flex-end; margin-bottom: 18px; padding: 16px 20px; }
.f { display: flex; flex-direction: column; gap: 7px; font-size: 12.5px; font-weight: 600; color: var(--mi-muted); }
.f select { min-width: 170px; }
.f-area select { min-width: 250px; }
.chips { display: flex; flex-wrap: wrap; gap: 6px; }
.kpis { display: grid; grid-template-columns: repeat(4, minmax(0, 1fr)); gap: 14px; margin-bottom: 18px; }
.kpi { background: var(--mi-surface); border: 1px solid var(--mi-line); border-radius: var(--mi-radius); padding: 16px 18px 12px; cursor: pointer; text-align: left; font: inherit; color: inherit; box-shadow: var(--mi-shadow); transition: border-color .15s, box-shadow .15s; min-width: 0; }
.kpi:hover { border-color: var(--mi-accent); }
.kpi[aria-pressed="true"] { border-color: var(--mi-accent); box-shadow: 0 0 0 1px var(--mi-accent) inset, var(--mi-shadow); }
.kpi-top { display: flex; align-items: center; gap: 10px; }
.kpi-ic { width: 36px; height: 36px; border-radius: 10px; background: var(--mi-accent-weak); color: var(--mi-accent); display: grid; place-items: center; flex: none; }
.kpi-l { font-size: 13.5px; font-weight: 600; color: var(--mi-text); line-height: 1.25; }
.kpi-v { font-size: 28px; font-weight: 800; letter-spacing: -.025em; margin: 12px 0 8px; font-variant-numeric: tabular-nums; }
.kpi-d { display: flex; flex-wrap: wrap; gap: 6px; margin-bottom: 8px; }
.card { margin-bottom: 18px; }
.card-h { display: flex; justify-content: space-between; align-items: flex-start; gap: 14px; flex-wrap: wrap; margin-bottom: 8px; }
.card-tools { display: flex; gap: 10px; align-items: center; flex-wrap: wrap; }
.card-sub { display: flex; gap: 20px; flex-wrap: wrap; margin: 4px 0 8px; }
.muted { max-width: 680px; }
.seg { display: inline-flex; background: var(--mi-surface-2); border: 1px solid var(--mi-line); border-radius: 10px; padding: 3px; gap: 2px; }
.seg button { font: inherit; font-size: 13px; font-weight: 600; border: 0; background: transparent; color: var(--mi-muted); padding: 6px 12px; cursor: pointer; border-radius: 7px; }
.seg button[aria-checked="true"] { background: var(--mi-surface); color: var(--mi-accent); box-shadow: var(--mi-shadow); }
.tog { font-size: 13.5px; color: var(--mi-text); display: inline-flex; gap: 8px; align-items: center; cursor: pointer; }
.tog input { position: absolute; opacity: 0; }
.tog span { width: 32px; height: 18px; border-radius: 999px; background: var(--mi-line); position: relative; transition: .15s; }
.tog span::after { content: ''; position: absolute; width: 14px; height: 14px; border-radius: 50%; background: #fff; top: 2px; left: 2px; transition: .15s; box-shadow: 0 1px 2px rgba(0,0,0,.2); }
.tog input:checked + span { background: var(--mi-accent); }
.tog input:checked + span::after { left: 16px; }
.tog input:focus-visible + span { outline: 2px solid var(--mi-accent); outline-offset: 2px; }
.legend { display: flex; gap: 16px; flex-wrap: wrap; font-size: 12.5px; color: var(--mi-muted); margin-top: 8px; }
.legend span { display: inline-flex; align-items: center; gap: 6px; }
.two { display: grid; grid-template-columns: minmax(0, 1.15fr) minmax(0, .85fr); gap: 18px; }
.pills { display: flex; flex-wrap: wrap; gap: 6px; margin-bottom: 8px; }
.pill { font-size: 12.5px; font-weight: 600; border-radius: 999px; padding: 5px 8px 5px 11px; background: var(--mi-surface-2); border: 1px solid var(--mi-line); display: inline-flex; gap: 6px; align-items: center; }
.pill button { border: 0; background: none; color: var(--mi-muted); cursor: pointer; font-size: 15px; line-height: 1; padding: 0 2px; }
.rank { max-height: 372px; overflow: auto; margin: 0 -6px; }
.rank-row { display: grid; grid-template-columns: 24px 1fr auto; gap: 10px; align-items: center; padding: 9px 8px; border-radius: 10px; font-size: 14px; cursor: pointer; }
.rank-row:hover { background: var(--mi-surface-2); }
.rank-row .n { color: var(--mi-muted); font-size: 12px; font-weight: 600; }
.rank-bar { height: 6px; border-radius: 3px; background: var(--mi-accent); opacity: .85; margin-top: 5px; }
.rank-row b { font-variant-numeric: tabular-nums; }
.rank-row.me { background: var(--mi-accent-weak); }
.tbl-wrap { overflow-x: auto; }
.tbl { width: 100%; border-collapse: collapse; font-size: 14px; }
.tbl th, .tbl td { text-align: right; padding: 10px 12px; border-bottom: 1px solid var(--mi-grid); white-space: nowrap; font-variant-numeric: tabular-nums; }
.tbl th:first-child, .tbl td:first-child { text-align: left; white-space: normal; padding-left: 0; }
.tbl thead th { color: var(--mi-muted); font-size: 12.5px; font-weight: 600; }
.tbl .grp td { text-align: left; font-weight: 700; color: var(--mi-text); font-size: 13px; padding-top: 20px; padding-left: 0; }
.tbl td .how { display: block; color: var(--mi-muted); font-size: 12.5px; margin-top: 2px; max-width: 520px; }
.tbl td.dc span { display: inline-block; border-radius: 999px; padding: 2px 8px; font-size: 12.5px; font-weight: 600; }
.tbl td.d-good span { background: var(--mi-good-weak); } .tbl td.d-bad span { background: var(--mi-bad-weak); }
.foot { color: var(--mi-muted); font-size: 12.5px; padding: 6px 0 20px; line-height: 1.5; }
.dlg { border: 1px solid var(--mi-line); border-radius: 18px; background: var(--mi-surface); color: var(--mi-text); width: min(660px, 92vw); padding: 24px; box-shadow: var(--mi-shadow-lg); }
.dlg::backdrop { background: rgba(15, 23, 42, .45); }
.dlg h3 { margin: 0 0 4px; font-size: 18px; }
.dlg textarea { width: 100%; font: 12.5px/1.45 ui-monospace, Menlo, monospace; background: var(--mi-surface-2); margin-top: 12px; resize: vertical; }
.dlg-preview iframe { width: 100%; border: 1px solid var(--mi-line); border-radius: 14px; margin-top: 12px; background: transparent; }
.dlg-actions { display: flex; justify-content: flex-end; gap: 8px; margin-top: 14px; }
.skel { color: transparent !important; background: linear-gradient(90deg, var(--mi-grid), var(--mi-line), var(--mi-grid)); background-size: 200% 100%; animation: sk 1.2s infinite; border-radius: 6px; }
@keyframes sk { to { background-position: -200% 0; } }
.pr-top, .pr-bottom { display: none; }
@media (max-width: 1020px) { .kpis { grid-template-columns: repeat(2, minmax(0, 1fr)); } .two { grid-template-columns: 1fr; } }
@media (max-width: 560px) { .kpi-v { font-size: 23px; } .f, .f select, .f-area select { width: 100%; min-width: 0; } .ph-r .btn.ghost { flex: 1; justify-content: center; } }
@media print {
  @page { size: letter; margin: 0.45in; }
  :root, :root[data-theme="dark"] { --mi-bg: #fff; --mi-surface: #fff; --mi-surface-2: #fff; --mi-text: #0f172a; --mi-muted: #4b5563; --mi-line: #e5e7eb; --mi-grid: #eef0f3; --mi-shadow: none; }
  .no-print, dialog, .toast { display: none !important; }
  .pr-top { display: flex; align-items: center; gap: 14px; border-bottom: 3px solid var(--mi-accent); padding: 0 0 12px; margin-bottom: 4px; }
  .pr-photo { width: 58px; height: 58px; border-radius: 50%; object-fit: cover; }
  .pr-who { display: grid; gap: 2px; font-size: 11.5px; color: var(--mi-muted); }
  .pr-who b { font-size: 16px; color: var(--mi-accent); }
  .pr-logo { margin-left: auto; max-height: 48px; max-width: 170px; object-fit: contain; }
  .pr-bottom { display: block; }
  .ph { padding: 14px 0 8px; }
  .card, .kpi { break-inside: avoid; box-shadow: none; }
  .kpis { grid-template-columns: repeat(4, 1fr); gap: 8px; }
  .kpi { padding: 10px 12px 6px; } .kpi-v { font-size: 20px; margin: 6px 0 4px; } .kpi-ic { width: 28px; height: 28px; }
  .two { grid-template-columns: 1fr 1fr; }
  .rank { max-height: none; }
  .tbl .how { display: none !important; }
  body { font-size: 12px; }
}
`;

const PAGE_JS_BODY = String.raw`
const qs = new URLSearchParams(location.search);
const state = {
  area: qs.get('area') || 'all', type: qs.get('type') || 'all', band: qs.get('band') || 'all',
  period: qs.get('period') || '', metric: qs.get('metric') || 'median_sold_price', range: qs.get('range') || '5y',
  yoy: qs.get('yoy') !== '0', smooth: qs.get('smooth') === '1', cmp: (qs.get('cmp') || '').split(',').filter(Boolean).slice(0, 4), rank: qs.get('rank') || 'city',
};
let OPT = null, SUM = null;
const $ = id => document.getElementById(id);
const seg = () => state.area + '|' + state.type + '|' + state.band;
const COLORS = ['var(--mi-accent)', 'var(--mi-accent-2)', '#7c5cc4', '#2f9e6b', '#c2417a'];

function flyerLink() {
  const p = new URLSearchParams({ area: state.area, type: state.type, band: state.band, metric: state.metric, period: state.period });
  $('act-flyer').href = '/flyers?' + p;
}
function syncUrl() {
  const p = new URLSearchParams();
  for (const k of ['area', 'type', 'band', 'metric', 'range', 'rank']) {
    const def = { area: 'all', type: 'all', band: 'all', metric: 'median_sold_price', range: '5y', rank: 'city' }[k];
    if (state[k] !== def) p.set(k, state[k]);
  }
  if (state.period && OPT && state.period !== OPT.latestComplete) p.set('period', state.period);
  if (!state.yoy) p.set('yoy', '0');
  if (state.smooth) p.set('smooth', '1');
  if (state.cmp.length) p.set('cmp', state.cmp.join(','));
  history.replaceState(null, '', location.pathname + (p.toString() ? '?' + p : ''));
  if (OPT) flyerLink();
}

function areaLabel(a) { const x = OPT.areas.find(z => z.key === a); return x ? x.label : a; }
function selLabel() {
  return [areaLabel(state.area), state.type !== 'all' ? OPT.types[state.type] : null, state.band !== 'all' ? OPT.bands[state.band] : null].filter(Boolean).join(' · ');
}

function chips(host, dict, key) {
  host.textContent = '';
  for (const k in dict) {
    const b = MI.el('button', { class: 'chip', type: 'button', role: 'radio', 'aria-checked': String(state[key] === k) }, dict[k]);
    b.onclick = () => { state[key] = k; chips(host, dict, key); refresh(); };
    host.appendChild(b);
  }
}
function segButtons(host, dict, key, after) {
  host.textContent = '';
  for (const k in dict) {
    const b = MI.el('button', { type: 'button', role: 'radio', 'aria-checked': String(state[key] === k) }, dict[k]);
    b.onclick = () => { state[key] = k; segButtons(host, dict, key, after); after(); syncUrl(); };
    host.appendChild(b);
  }
}

function fillAreaSelect(sel, withAll, skip) {
  sel.textContent = '';
  if (!withAll) sel.appendChild(MI.el('option', { value: '' }, '+ Add an area'));
  const groups = { all: 'Region', county: 'Counties', city: 'Cities', zip: 'ZIP codes' };
  for (const kind in groups) {
    const og = MI.el('optgroup', { label: groups[kind] });
    OPT.areas.filter(a => a.kind === kind && !(skip || []).includes(a.key)).forEach(a => og.appendChild(MI.el('option', { value: a.key }, a.label)));
    if (og.children.length) sel.appendChild(og);
  }
}

function fillPeriods() {
  const sel = $('f-period'); sel.textContent = '';
  let p = OPT.latestComplete;
  for (let i = 0; i < 36 && p >= OPT.months.first; i++, p = MI.shiftMonth(p, -1)) sel.appendChild(MI.el('option', { value: p }, MI.monthLabel(p)));
  sel.value = state.period;
}

function fillMetricSelect() {
  const sel = $('c-metric'); sel.textContent = '';
  const groups = {};
  for (const k in OPT.metrics) (groups[OPT.metrics[k].group] = groups[OPT.metrics[k].group] || []).push(k);
  for (const g in groups) {
    const og = MI.el('optgroup', { label: g });
    groups[g].forEach(k => og.appendChild(MI.el('option', { value: k }, OPT.metrics[k].label)));
    sel.appendChild(og);
  }
  sel.value = state.metric;
}

function deltaSpan(cur, ref, m, label) {
  const d = MI.delta(cur, ref, m.format, m.good);
  const sp = MI.el('span', { class: 'pill-d d-' + (d ? d.tone : 'neutral') });
  sp.appendChild(document.createTextNode(d ? (d.dir === 'up' ? '▲ ' : d.dir === 'down' ? '▼ ' : '') + d.text + ' ' : '— '));
  sp.appendChild(MI.el('small', {}, label));
  return sp;
}

async function renderKpis() {
  const host = $('kpis'); host.textContent = '';
  const from = MI.shiftMonth(state.period, -12);
  const spark = await MI.api('series', { seg: seg(), metrics: HEADLINE.slice(0, 6).join(','), from, to: state.period }).catch(() => null);
  const spark2 = await MI.api('series', { seg: seg(), metrics: HEADLINE.slice(6).join(','), from, to: state.period }).catch(() => null);
  HEADLINE.forEach(k => {
    const m = OPT.metrics[k], v = SUM.metrics[k];
    const b = MI.el('button', { class: 'kpi', type: 'button', 'aria-pressed': String(state.metric === k), title: m.how });
    const top = MI.el('div', { class: 'kpi-top' });
    const ic = MI.el('span', { class: 'kpi-ic' }); ic.innerHTML = ICON_SVG[k]; // our own static icon markup
    top.appendChild(ic); top.appendChild(MI.el('span', { class: 'kpi-l' }, m.label));
    b.appendChild(top);
    b.appendChild(MI.el('div', { class: 'kpi-v' }, MI.fmt(v.value, m.format)));
    const d = MI.el('div', { class: 'kpi-d' });
    d.appendChild(deltaSpan(v.value, v.yoy, m, 'YoY'));
    d.appendChild(deltaSpan(v.value, v.prev, m, 'MoM'));
    b.appendChild(d);
    const src = (spark && spark.series[k]) || (spark2 && spark2.series[k]);
    if (src) b.appendChild(MI.sparkline(src, 'var(--mi-accent)'));
    b.onclick = () => { state.metric = k; $('c-metric').value = k; renderKpiPressed(); renderMain(); renderCompare(); renderRank(); syncUrl(); };
    host.appendChild(b);
  });
}
function renderKpiPressed() { [...$('kpis').children].forEach((b, i) => b.setAttribute('aria-pressed', String(HEADLINE[i] === state.metric))); }

function rangeFrom() {
  const n = { '1y': 12, '3y': 36, '5y': 60, all: 1000 }[state.range];
  const f = MI.shiftMonth(state.period, -(n - 1));
  return f < OPT.months.first ? OPT.months.first : f;
}

/* Click a chart point: the listings behind that month for an area (same type and price band). */
const BAND_RANGE = { 'under-300k': [1, 299999], '300k-500k': [300000, 499999], '500k-1m': [500000, 999999], '1m-2m': [1000000, 1999999], '2m-plus': [2000000, null] };
function drillMonth(period, area, value, note) {
  const [y, mo] = period.split('-').map(Number);
  const last = new Date(Date.UTC(y, mo, 0)).getUTCDate();
  const q = new URLSearchParams({ metric: state.metric, a: period + '-01', b: period + '-' + String(last).padStart(2, '0') });
  if (area !== 'all') { const [kind, name] = area.split(':'); q.set(kind === 'county' ? 'county' : kind === 'city' ? 'city' : 'zip', name); }
  if (state.type !== 'all') q.set('type', state.type);
  const br = BAND_RANGE[state.band];
  if (br) { q.set('price_min', br[0]); if (br[1] != null) q.set('price_max', br[1]); }
  MI.drill.open({ q, metric: OPT.metrics[state.metric], value: note ? null : value, period: MI.monthLabel(period), group: area !== state.area ? areaLabel(area) : '' });
}

async function renderMain() {
  const m = OPT.metrics[state.metric];
  $('chart-title').textContent = m.label + ' · ' + selLabel();
  $('chart-how').textContent = m.how + ' Click any point on the chart to see the listings behind it.';
  const from = rangeFrom();
  const cur = await MI.api('series', { seg: seg(), metrics: state.metric, from, to: state.period });
  const series = [{ name: MI.monthLabel(state.period).slice(-4) + ' trend', values: cur.series[state.metric], color: 'var(--mi-accent)', area: true }];
  if (state.yoy) {
    const prev = await MI.api('series', { seg: seg(), metrics: state.metric, from: MI.shiftMonth(from, -12), to: MI.shiftMonth(state.period, -12) });
    const map = Object.fromEntries(prev.periods.map((p, i) => [MI.shiftMonth(p, 12), prev.series[state.metric][i]]));
    series.push({ name: 'Year before', values: cur.periods.map(p => map[p] ?? null), color: 'var(--mi-muted)', dash: true, width: 1.5 });
  }
  series[0].name = selLabel() + (state.smooth ? ' (3-month average)' : '');
  if (state.smooth) {
    const avg = vals => vals.map((v, i) => { const w = vals.slice(Math.max(0, i - 2), i + 1).filter(x => x != null); return w.length ? w.reduce((a, b) => a + b, 0) / w.length : null; });
    series.forEach(sr => { sr.values = avg(sr.values); });
  }
  MI.lineChart($('main-chart'), { periods: cur.periods, series, format: m.format, height: 320, zeroBase: ['int'].includes(m.format), label: m.label + ' over time',
    onClick: (i, k) => drillMonth(k ? MI.shiftMonth(cur.periods[i], -12) : cur.periods[i], state.area, series[k].values[i], state.smooth ? 'Value on chart is a 3-month average' : '') });
  const lg = $('main-legend'); lg.textContent = '';
  series.forEach(s => { const sp = MI.el('span'); const sw = MI.el('i', { class: 'mi-sw' }); sw.style.background = s.color; sp.appendChild(sw); sp.appendChild(document.createTextNode(s.name)); lg.appendChild(sp); });
}

async function renderCompare() {
  const m = OPT.metrics[state.metric];
  $('cmp-sub').textContent = m.label + ' by area · ' + [state.type !== 'all' ? OPT.types[state.type] : 'all homes', state.band !== 'all' ? OPT.bands[state.band] : null].filter(Boolean).join(', ');
  fillAreaSelect($('cmp-add'), false, [state.area, ...state.cmp]);
  const pills = $('cmp-pills'); pills.textContent = '';
  const areas = [state.area, ...state.cmp];
  areas.forEach((a, i) => {
    const p = MI.el('span', { class: 'pill' });
    const sw = MI.el('i', { class: 'mi-sw' }); sw.style.background = COLORS[i]; p.appendChild(sw);
    p.appendChild(document.createTextNode(areaLabel(a)));
    if (i) { const x = MI.el('button', { type: 'button', 'aria-label': 'Remove ' + areaLabel(a) }, '×'); x.onclick = () => { state.cmp = state.cmp.filter(z => z !== a); renderCompare(); syncUrl(); }; p.appendChild(x); }
    pills.appendChild(p);
  });
  const segs = areas.map(a => a + '|' + state.type + '|' + state.band).join(',');
  const data = await MI.api('compare', { segs, metric: state.metric, from: MI.shiftMonth(state.period, -35), to: state.period });
  const periods = data.series[0].periods;
  const series = data.series.map((s, i) => {
    const map = Object.fromEntries(s.periods.map((p, k) => [p, s.values[k]]));
    return { name: areaLabel(areas[i]), values: periods.map(p => map[p] ?? null), color: COLORS[i], width: i ? 1.75 : 2.5 };
  });
  MI.lineChart($('cmp-chart'), { periods, series, format: m.format, height: 260, zeroBase: false, label: 'Compare areas',
    onClick: (i, k) => drillMonth(periods[i], areas[k], series[k].values[i]) });
}

async function renderRank() {
  const m = OPT.metrics[state.metric];
  const kind = state.rank;
  $('rank-title').textContent = m.label + ' by ' + ({ city: 'city', zip: 'ZIP code', county: 'county' })[kind];
  $('rank-sub').textContent = MI.monthLabel(state.period) + ' · areas with at least 5 sales';
  const data = await MI.api('ranking', { metric: state.metric, period: state.period, kind, type: state.type, band: state.band });
  const rows = data.rows.filter(r => (r.sales || 0) >= 5 || ['active_inventory', 'new_listings', 'unsold', 'pending_inventory', 'new_contracts'].includes(state.metric));
  const host = $('rank'); host.textContent = '';
  if (!rows.length) { host.appendChild(MI.el('p', { class: 'muted' }, 'Not enough sales to rank areas for this selection.')); return; }
  const max = Math.max(...rows.map(r => Math.abs(r.value)));
  rows.forEach((r, i) => {
    const row = MI.el('div', { class: 'rank-row' + (r.area === state.area ? ' me' : ''), role: 'button', tabindex: '0', title: 'Show ' + r.label });
    row.appendChild(MI.el('span', { class: 'n' }, String(i + 1)));
    const name = MI.el('div'); name.appendChild(MI.el('div', {}, r.label));
    const bar = MI.el('div', { class: 'rank-bar' }); bar.style.width = Math.max(2, Math.abs(r.value) / max * 100) + '%'; name.appendChild(bar);
    row.appendChild(name); row.appendChild(MI.el('b', {}, MI.fmt(r.value, m.format)));
    const go = () => { state.area = r.area; $('f-area').value = r.area; refresh(); window.scrollTo({ top: 0, behavior: 'smooth' }); };
    row.onclick = go; row.onkeydown = e => { if (e.key === 'Enter') go(); };
    host.appendChild(row);
  });
}

function changeCell(d) {
  const td = MI.el('td', { class: 'dc d-' + (d ? d.tone : 'neutral') });
  td.appendChild(MI.el('span', {}, d ? d.text : '—'));
  return td;
}
function renderTable() {
  const t = $('tbl'); t.textContent = '';
  $('tbl-sub').textContent = selLabel() + ' · ' + MI.monthLabel(state.period) + ', compared with ' + MI.monthLabel(SUM.prevPeriod) + ' and ' + MI.monthLabel(SUM.yoyPeriod);
  const head = MI.el('thead'), hr = MI.el('tr');
  ['Metric', MI.monthLabel(state.period), MI.monthLabel(SUM.prevPeriod), 'Change', MI.monthLabel(SUM.yoyPeriod), 'Change'].forEach(h => hr.appendChild(MI.el('th', {}, h)));
  head.appendChild(hr); t.appendChild(head);
  const body = MI.el('tbody'); let grp = '';
  for (const k in OPT.metrics) {
    const m = OPT.metrics[k], v = SUM.metrics[k];
    if (m.group !== grp) { grp = m.group; const gr = MI.el('tr', { class: 'grp' }); gr.appendChild(MI.el('td', { colspan: '6' }, grp)); body.appendChild(gr); }
    const tr = MI.el('tr');
    const name = MI.el('td'); name.appendChild(document.createTextNode(m.label)); name.appendChild(MI.el('span', { class: 'how' }, m.how)); tr.appendChild(name);
    tr.appendChild(MI.el('td', {}, MI.fmt(v.value, m.format)));
    tr.appendChild(MI.el('td', {}, MI.fmt(v.prev, m.format)));
    const d1 = MI.delta(v.value, v.prev, m.format, m.good); tr.appendChild(changeCell(d1));
    tr.appendChild(MI.el('td', {}, MI.fmt(v.yoy, m.format)));
    const d2 = MI.delta(v.value, v.yoy, m.format, m.good); tr.appendChild(changeCell(d2));
    body.appendChild(tr);
  }
  t.appendChild(body);
}

function renderHero() {
  const m = SUM.metrics;
  $('hero-eyebrow').textContent = MI.monthLabel(state.period) + ' market report';
  $('hero-title').textContent = selLabel();
  const parts = [];
  if (m.median_sold_price.value != null) {
    const d = MI.delta(m.median_sold_price.value, m.median_sold_price.yoy, 'usd', 'up');
    parts.push('The median home sold for ' + MI.fmt(m.median_sold_price.value, 'usd') + (d ? ' (' + d.text + ' from a year ago)' : '') + '.');
  }
  if (m.units_sold.value != null) {
    const d = MI.delta(m.units_sold.value, m.units_sold.yoy, 'int', 'up');
    parts.push(MI.fmt(m.units_sold.value, 'int') + ' homes sold' + (d ? ', ' + d.text + ' year over year' : '') + '.');
  }
  if (m.months_supply.value != null) {
    const ms = m.months_supply.value;
    parts.push(MI.fmt(ms, 'dec1') + ' months of supply: ' + (ms < 4 ? 'a seller\'s market' : ms <= 6 ? 'a balanced market' : 'a buyer\'s market') + '.');
  }
  $('hero-sub').textContent = SUM.found ? parts.join(' ') : 'No sales recorded for this selection in ' + MI.monthLabel(state.period) + '. Try a wider area or price range.';
}

async function refresh() {
  syncUrl();
  try {
    SUM = await MI.api('summary', { seg: seg(), period: state.period });
    renderHero(); renderTable();
    await Promise.all([renderKpis(), renderMain(), renderCompare(), renderRank()]);
  } catch (e) {
    $('hero-sub').textContent = 'Could not load market data: ' + e.message;
  }
}

function openDialog(title, text, code, previewSrc) {
  $('dlg-title').textContent = title; $('dlg-text').textContent = text; $('dlg-code').value = code;
  const pv = $('dlg-preview'); pv.textContent = '';
  if (previewSrc) pv.appendChild(MI.el('iframe', { src: previewSrc, height: '360', title: 'Embed preview', loading: 'lazy' }));
  $('dlg').showModal();
}
$('dlg-copy').onclick = async () => { await navigator.clipboard.writeText($('dlg-code').value); toast('Copied'); };
$('act-share').onclick = async () => { await navigator.clipboard.writeText(location.href); toast('Link copied'); };
$('act-print').onclick = () => window.print();
$('act-embed').onclick = () => {
  const p = new URLSearchParams({ area: state.area, type: state.type, band: state.band, metric: state.metric });
  const branded = ME && ME.embedBranding;
  if (branded) p.set('agent', ME.publicId);
  const src = location.origin + '/embed?' + p;
  const code = '<iframe src="' + src + '" title="' + OPT.metrics[state.metric].label.replace(/"/g, '') + ' – ' + selLabel().replace(/"/g, '') + '" width="100%" height="400" style="border:0;max-width:640px" loading="lazy"></iframe>';
  openDialog('Embed this chart', 'Paste this into any website. Anyone can see it, it updates itself every month' + (branded ? ' and it shows your saved branding.' : '. Turn on branding for embeds in My branding to add your name and photo.'), code, src);
};
$('act-csv').onclick = () => {
  const rows = [['Metric', state.period, SUM.prevPeriod, SUM.yoyPeriod, 'How it is calculated']];
  for (const k in OPT.metrics) rows.push([OPT.metrics[k].label, SUM.metrics[k].value, SUM.metrics[k].prev, SUM.metrics[k].yoy, OPT.metrics[k].how]);
  const csv = rows.map(r => r.map(v => v == null ? '' : '"' + String(v).replace(/"/g, '""') + '"').join(',')).join('\n');
  const a = MI.el('a', { href: URL.createObjectURL(new Blob([csv], { type: 'text/csv' })), download: 'market-' + seg().replace(/[|: ]/g, '-') + '-' + state.period + '.csv' });
  document.body.appendChild(a); a.click(); a.remove();
};

(async function init() {
  OPT = await MI.api('options');
  if (!state.period || state.period > OPT.latestComplete) state.period = OPT.latestComplete;
  if (!OPT.areas.some(a => a.key === state.area)) state.area = 'all';
  if (!OPT.metrics[state.metric]) state.metric = 'median_sold_price';
  state.cmp = state.cmp.filter(a => OPT.areas.some(z => z.key === a) && a !== state.area);
  fillAreaSelect($('f-area'), true); $('f-area').value = state.area;
  $('f-area').onchange = e => { state.area = e.target.value; state.cmp = state.cmp.filter(a => a !== state.area); refresh(); };
  chips($('f-type'), OPT.types, 'type');
  const bands = OPT.bands; chips($('f-band'), bands, 'band');
  fillPeriods(); $('f-period').onchange = e => { state.period = e.target.value; refresh(); };
  fillMetricSelect(); $('c-metric').onchange = e => { state.metric = e.target.value; renderKpiPressed(); renderMain(); renderCompare(); renderRank(); syncUrl(); };
  segButtons($('c-range'), { '1y': '1Y', '3y': '3Y', '5y': '5Y', all: 'All' }, 'range', renderMain);
  segButtons($('rank-kind'), { city: 'Cities', zip: 'ZIPs', county: 'Counties' }, 'rank', renderRank);
  $('c-smooth').checked = state.smooth; $('c-smooth').onchange = e => { state.smooth = e.target.checked; renderMain(); syncUrl(); };
  $('c-yoy').checked = state.yoy; $('c-yoy').onchange = e => { state.yoy = e.target.checked; renderMain(); syncUrl(); };
  $('cmp-add').onchange = e => { if (e.target.value && state.cmp.length < 4) { state.cmp.push(e.target.value); renderCompare(); syncUrl(); } };
  $('source').textContent = OPT.source + ' Figures for ' + MI.monthLabel(OPT.currentPartial) + ' appear once the month ends.';
  await refresh();
})().catch(e => { $('hero-sub').textContent = 'Could not load market data: ' + e.message; });
`;
