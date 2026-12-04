/**
 * market-insights/drill.js
 *
 * The "listings behind this number" side panel, shared by the dashboard and the explorer.
 * Pages add DRILL_HTML to the body, DRILL_CSS to the styles and DRILL_JS after CLIENT_LIB,
 * then call MI.drill.open({ q, metric, value, period, group }) where q holds the
 * /api/market/listings parameters (metric, a, b, filters, optional breakout + group).
 */

import { icon, scriptJson } from './client.js';
import { SOURCE_NOTE } from './metrics-meta.js';

export const DRILL_HTML = `
<div class="dr-back" id="dr-back" hidden></div>
<aside class="drawer" id="drawer" hidden aria-labelledby="dr-title" role="dialog" aria-modal="true">
  <div class="dr-h">
    <div><p class="eyebrow" id="dr-eyebrow">Listings</p><h2 id="dr-title"></h2><p class="muted" id="dr-sub"></p></div>
    <div class="dr-act"><button class="btn ghost" id="dr-csv" type="button">${icon('download')}CSV</button>
      <button class="icon-btn" id="dr-close" type="button" aria-label="Close">×</button></div>
  </div>
  <div class="dr-stats" id="dr-stats"></div>
  <div class="dr-body"><table class="tbl dr-tbl" id="dr-tbl"></table></div>
  <p class="dr-note" id="dr-note"></p>
</aside>`;

export const DRILL_CSS = `
.dr-back { position: fixed; inset: 0; background: rgba(15, 23, 42, .35); z-index: 60; }
.drawer { position: fixed; top: 0; right: 0; bottom: 0; width: min(980px, 100vw); background: var(--mi-surface); z-index: 61; box-shadow: var(--mi-shadow-lg); display: flex; flex-direction: column; padding: 22px 24px; }
.drawer[hidden], .dr-back[hidden] { display: none; }
.dr-h { display: flex; justify-content: space-between; gap: 16px; align-items: flex-start; }
.dr-h h2 { margin: 0; font-size: 22px; letter-spacing: -.01em; }
.dr-act { display: flex; gap: 8px; }
.dr-act .icon-btn { font-size: 22px; line-height: 1; }
.dr-stats { display: flex; gap: 10px; flex-wrap: wrap; margin: 14px 0; }
.dr-stats div { background: var(--mi-surface-2); border: 1px solid var(--mi-line); border-radius: 12px; padding: 10px 14px; min-width: 120px; }
.dr-stats b { display: block; font-size: 18px; } .dr-stats span { font-size: 12px; color: var(--mi-muted); }
.dr-body { flex: 1; overflow: auto; border: 1px solid var(--mi-line); border-radius: 12px; }
.dr-tbl th { cursor: pointer; user-select: none; }
.dr-tbl .l { text-align: left !important; } .dr-tbl td.l { white-space: normal; min-width: 150px; }
.dr-tbl th[aria-sort="ascending"]::after { content: ' ▲'; } .dr-tbl th[aria-sort="descending"]::after { content: ' ▼'; }
.dr-tbl tr.med td { background: var(--mi-accent-weak); }
.dr-tbl td.tag span { display: inline-block; font-size: 11px; font-weight: 700; border-radius: 6px; padding: 2px 6px; margin-right: 4px; background: var(--mi-neutral-weak); color: var(--mi-muted); }
.dr-note { font-size: 12.5px; color: var(--mi-muted); margin: 10px 0 0; }
@media print { .drawer, .dr-back { display: none !important; } }`;

/* Browser code, kept as text (the bundler would rename helpers inside a toString()'d function). Uses only MI and DOM globals. */
const DRILL_CLIENT = String.raw`function drillClient(SOURCE) {
  const $ = id => document.getElementById(id);
  const COLS = [
    ['ListingId', 'MLS #', null], ['StandardStatus', 'Status', null], ['PropertySubType', 'Style', null],
    ['place', 'Location', null], ['BedroomsTotal', 'Beds', 'int'], ['BathroomsTotalInteger', 'Baths', 'int'], ['LivingArea', 'Sq ft', 'int'],
    ['OriginalListPrice', 'Original list', 'usd2'], ['ListPrice', 'List', 'usd2'], ['ClosePrice', 'Sold', 'usd2'],
    ['ListingContractDate', 'Listed', 'date'], ['ContractDate', 'Contract', 'date'], ['CloseDate', 'Closed', 'date'], ['OffMarketDate', 'Off market', 'date'],
    ['dom', 'Days to contract', 'int'], ['tags', 'Notes', null],
  ];
  const SHOW = {
    sold: ['ListingId', 'PropertySubType', 'place', 'BedroomsTotal', 'BathroomsTotalInteger', 'LivingArea', 'OriginalListPrice', 'ClosePrice', 'ListingContractDate', 'ContractDate', 'CloseDate', 'dom', 'tags'],
    listed: ['ListingId', 'StandardStatus', 'PropertySubType', 'place', 'BedroomsTotal', 'BathroomsTotalInteger', 'LivingArea', 'OriginalListPrice', 'ListPrice', 'ListingContractDate', 'tags'],
    'went under contract': ['ListingId', 'StandardStatus', 'PropertySubType', 'place', 'BedroomsTotal', 'LivingArea', 'ListPrice', 'ListingContractDate', 'ContractDate', 'dom', 'tags'],
    'came off the market unsold': ['ListingId', 'StandardStatus', 'PropertySubType', 'place', 'BedroomsTotal', 'LivingArea', 'OriginalListPrice', 'ListPrice', 'ListingContractDate', 'OffMarketDate', 'tags'],
  };
  const LEFT = ['place', 'PropertySubType', 'ListingId', 'StandardStatus', 'tags'];
  const titleCase = s => s.toLowerCase().replace(/(^|[\s.-])([a-z])/g, (_, p, c) => p + c.toUpperCase());
  const titleFirst = s => s ? s[0].toUpperCase() + s.slice(1) : '';
  const dayDiff = (a, b) => a && b ? Math.round((Date.parse(b) - Date.parse(a)) / 864e5) : null;
  const shortDate = d => d ? MI.monthLabel(d) : '—';
  const medianOf = xs => { const v = xs.filter(x => x != null).sort((a, b) => a - b); if (!v.length) return null; const m = v.length >> 1; return v.length % 2 ? v[m] : (v[m - 1] + v[m]) / 2; };
  const priceKeyOf = kind => kind === 'sold' ? 'ClosePrice' : kind === 'listed' || kind.startsWith('came') ? 'OriginalListPrice' : 'ListPrice';
  let drill = null, seq = 0;

  const cols = () => { const show = SHOW[drill.d.kind] || SHOW.listed.concat(['ContractDate']); return COLS.filter(c => show.includes(c[0])); };

  function draw() {
    const t = $('dr-tbl'); t.textContent = '';
    const cs = cols(), rows = drill.d.listings.slice();
    if (drill.sort) rows.sort((a, b) => { const x = a[drill.sort], y = b[drill.sort]; return (x == null) - (y == null) || (x < y ? -1 : x > y ? 1 : 0) * drill.dir; });
    const pk = priceKeyOf(drill.d.kind);
    const pv = rows.map(x => x[pk]).filter(v => v != null).sort((a, b) => a - b), mid = pv.length >> 1;
    const medSet = new Set(pv.length ? (pv.length % 2 ? [pv[mid]] : [pv[mid - 1], pv[mid]]) : []);
    const th = MI.el('thead'), hr = MI.el('tr');
    cs.forEach(([k, l]) => {
      const h = MI.el('th', { scope: 'col', class: LEFT.includes(k) ? 'l' : '' }, l);
      if (drill.sort === k) h.setAttribute('aria-sort', drill.dir > 0 ? 'ascending' : 'descending');
      if (k !== 'tags') h.onclick = () => { drill.dir = drill.sort === k ? -drill.dir : -1; drill.sort = k; draw(); };
      hr.appendChild(h);
    });
    th.appendChild(hr); t.appendChild(th);
    const tb = MI.el('tbody');
    for (const x of rows) {
      const tr = MI.el('tr');
      if (x[pk] != null && medSet.has(x[pk])) tr.className = 'med';
      for (const [k, , f] of cs) {
        const td = MI.el('td', { class: LEFT.includes(k) ? 'l' : '' });
        if (k === 'tags') { td.className = 'tag l'; x.tags.forEach(g => td.appendChild(MI.el('span', {}, g))); }
        else if (f === 'date') td.textContent = shortDate(x[k]);
        else if (f) td.textContent = x[k] == null ? '—' : MI.fmt(x[k], f);
        else td.textContent = k === 'PropertySubType' ? (x[k] || '—').replace('Single Family Residence', 'Single family') : (x[k] ?? '—');
        tr.appendChild(td);
      }
      tb.appendChild(tr);
    }
    t.appendChild(tb);
  }

  /** o = { q: URLSearchParams for /listings, metric: { label, format }, value, period, group } */
  async function open(o) {
    const my = ++seq;
    ['dr-title', 'dr-sub', 'dr-stats', 'dr-tbl', 'dr-note'].forEach(id => { $(id).textContent = ''; });
    $('dr-title').textContent = 'Loading…';
    $('dr-eyebrow').textContent = o.metric.label + ' · ' + o.period;
    $('drawer').hidden = false; $('dr-back').hidden = false; document.body.style.overflow = 'hidden';
    $('dr-close').focus();
    try {
      const d = await MI.api('listings?' + o.q.toString());
      if (my !== seq) return;
      d.listings.forEach(x => {
        x.place = [x.SubdivisionName && titleCase(x.SubdivisionName), x.City && titleCase(x.City.trim()), x.PostalCode].filter(Boolean).join(', ');
        x.dom = dayDiff(x.ListingContractDate, x.ContractDate);
        x.tags = [x.SoldFinancingType === 'Cash' && d.kind === 'sold' ? 'Cash' : null, x.GulfAccessYN ? 'Gulf' : x.WaterfrontYN ? 'Water' : null, x.PoolPrivateYN ? 'Pool' : null, x.NewConstructionYN ? 'New' : null, x.Distressed ? 'Distressed' : null].filter(Boolean);
      });
      drill = { d, sort: null, dir: -1, label: (o.group ? o.group + ' · ' : '') + o.period };
      const n = d.total;
      $('dr-title').textContent = n.toLocaleString('en-US') + (n === 1 ? ' home ' : ' homes ') + d.kind + (d.family.startsWith('inventory') ? ' on ' + MI.monthLabel(d.b) : '');
      $('dr-sub').textContent = titleFirst(d.summary) + (o.group ? ' · ' + o.group : '') + ' · ' + o.period;
      const pk = priceKeyOf(d.kind);
      const stats = [];
      if (o.value != null) stats.push(['Value on chart', MI.fmt(o.value, o.metric.format)]);
      stats.push(['Median price', MI.fmt(medianOf(d.listings.map(x => x[pk])), 'usd')], ['Median sq ft', MI.fmt(medianOf(d.listings.map(x => x.LivingArea)), 'int')]);
      if (d.kind === 'sold' || d.kind === 'went under contract') stats.push(['Median days to contract', MI.fmt(medianOf(d.listings.map(x => x.dom)), 'int')]);
      for (const [l, v] of stats) { const b = MI.el('div'); b.appendChild(MI.el('b', {}, v)); b.appendChild(MI.el('span', {}, l)); $('dr-stats').appendChild(b); }
      if (n > d.listings.length) $('dr-note').textContent = 'Showing the ' + d.listings.length + ' most recent of ' + n.toLocaleString('en-US') + '. Narrow the filters to see them all. Stats above are for the rows shown.';
      else $('dr-note').textContent = 'Highlighted rows are the middle (median) ' + (d.kind === 'sold' ? 'sale' : 'listing') + ' by price. Street addresses are not stored; look up the MLS # in Matrix.';
      draw();
    } catch (e) { if (my === seq) { $('dr-title').textContent = 'Could not load listings'; $('dr-sub').textContent = e.message; } }
  }

  function close() { seq++; $('drawer').hidden = true; $('dr-back').hidden = true; document.body.style.overflow = ''; }
  $('dr-close').onclick = close; $('dr-back').onclick = close;
  document.addEventListener('keydown', e => { if (e.key === 'Escape' && !$('drawer').hidden) close(); });
  $('dr-csv').onclick = () => {
    if (!drill) return;
    const cs = cols();
    const cell = v => { const s = v == null ? '' : Array.isArray(v) ? v.join(' ') : String(v); return /[",\n]/.test(s) ? '"' + s.replace(/"/g, '""') + '"' : s; };
    const lines = [cs.map(c => c[1]).join(','), ...drill.d.listings.map(x => cs.map(([k]) => cell(x[k])).join(','))];
    lines.push('', cell($('dr-title').textContent + ' · ' + $('dr-sub').textContent), cell(SOURCE));
    const a = MI.el('a', { href: URL.createObjectURL(new Blob([lines.join('\n')], { type: 'text/csv' })), download: ('listings-' + drill.label).replace(/[^a-z0-9-]+/gi, '-').toLowerCase() + '.csv' });
    document.body.appendChild(a); a.click(); a.remove(); setTimeout(() => URL.revokeObjectURL(a.href), 2000);
  };
  MI.drill = { open, close };
}`;

export const DRILL_JS = `(${DRILL_CLIENT})(${scriptJson(SOURCE_NOTE)});`;
