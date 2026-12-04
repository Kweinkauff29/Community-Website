/**
 * market-insights/flyers.js
 *
 * Flyer studio (members only). Three designs (Editorial, Bold, Snapshot grid) in four sizes
 * (Letter for print/PDF, Instagram post, story, Facebook/LinkedIn post), drawn as SVG from live market
 * numbers and the member's saved branding.
 *   Preview: inline SVG.  PNG: the same SVG with fonts and images embedded, drawn to a canvas.
 *   PDF: the browser's print dialog on a Letter page with no margins ("Save as PDF").
 * All text placed in the SVG is escaped (xml()) and measured with canvas so nothing overflows.
 */

import { CLIENT_LIB, ICONS, METRIC_ICONS, esc, scriptJson, icon } from './client.js';
import { renderShell } from './shell.js';

const STAT_CHOICES = ['median_sold_price', 'units_sold', 'active_inventory', 'months_supply', 'median_days_to_contract', 'avg_sale_to_list', 'new_listings', 'pct_cash', 'median_sold_ppsf', 'pending_inventory', 'pct_above_list', 'sold_volume'];
const FLYER_ICONS = { ...METRIC_ICONS, median_sold_ppsf: 'tag', pending_inventory: 'clock', pct_above_list: 'percent', sold_volume: 'cash' };

export function renderFlyers({ member, me, hubUrl }) {
    const body = `
<main class="fs">
  <aside class="fs-panel" aria-label="Flyer settings">
    <div class="fs-sec">
      <h2>Design</h2>
      <div class="tpl" id="tpl" role="radiogroup" aria-label="Design">
        <button type="button" role="radio" data-v="editorial"><span class="tpl-th th-ed"><i></i><i></i><i></i></span>Editorial</button>
        <button type="button" role="radio" data-v="bold"><span class="tpl-th th-bo"><i></i><i></i><i></i></span>Bold</button>
        <button type="button" role="radio" data-v="grid"><span class="tpl-th th-gr"><i></i><i></i><i></i><i></i></span>Snapshot grid</button>
      </div>
    </div>
    <div class="fs-sec">
      <h2>Size</h2>
      <div class="sizes" id="size" role="radiogroup" aria-label="Size">
        <button type="button" role="radio" data-v="letter"><b>Letter</b><span>Print & PDF · 8.5 × 11 in</span></button>
        <button type="button" role="radio" data-v="square"><b>Instagram post</b><span>1080 × 1080</span></button>
        <button type="button" role="radio" data-v="story"><b>Story</b><span>Instagram & Facebook · 1080 × 1920</span></button>
        <button type="button" role="radio" data-v="landscape"><b>Social post</b><span>Facebook & LinkedIn · 1200 × 628</span></button>
      </div>
    </div>
    <div class="fs-sec">
      <h2>Market</h2>
      <label class="fld"><span>Area</span><select id="f-area"></select></label>
      <div class="row2">
        <label class="fld"><span>Home type</span><select id="f-type"></select></label>
        <label class="fld"><span>Price</span><select id="f-band"></select></label>
      </div>
      <label class="fld"><span>Month</span><select id="f-period"></select></label>
    </div>
    <div class="fs-sec">
      <h2>Numbers</h2>
      <label class="fld"><span>Headline number</span><select id="f-metric"></select></label>
      <div class="fld"><span>Supporting numbers <em id="stat-n"></em></span><div class="chips" id="f-stats"></div></div>
    </div>
    <div class="fs-sec">
      <h2>Words</h2>
      <label class="fld"><span>Headline</span><input type="text" id="f-title" maxlength="70" placeholder=""></label>
      <label class="fld"><span>Message <button type="button" class="link" id="f-auto">Write it for me</button></span><textarea id="f-msg" rows="4" maxlength="320"></textarea></label>
    </div>
    <div class="fs-sec">
      <h2>Colors</h2>
      <div class="clr-pick">
        <label><input type="color" id="f-p" aria-label="Main color"><span>Main</span></label>
        <label><input type="color" id="f-a" aria-label="Accent color"><span>Accent</span></label>
        <button type="button" class="link" id="f-reset">Use my saved colors</button>
      </div>
      <p class="hint">Your name, photo, logo and contact details come from <a href="/branding">My branding</a>.</p>
    </div>
  </aside>

  <section class="fs-stage">
    <div class="fs-bar">
      <div class="fs-bar-t"><b id="stage-title">Flyer</b><span id="stage-size"></span></div>
      <div class="fs-bar-a">
        <button class="btn ghost" id="x-caption" type="button">${icon('share')}Copy caption</button>
        <button class="btn ghost" id="x-pdf" type="button">${icon('print')}Print / PDF</button>
        <button class="btn" id="x-png" type="button">${icon('download')}Download PNG</button>
      </div>
    </div>
    <div class="fs-canvas" id="canvas"><div class="fs-paper" id="paper" aria-live="polite"><p class="fs-load">Loading market numbers…</p></div></div>
  </section>
</main>
<div id="print-area" aria-hidden="true"></div>`;
    const script = `
${CLIENT_LIB}
const ME = ${scriptJson(me)};
const ICON_PATHS = ${scriptJson(ICONS)};
const METRIC_ICON = ${scriptJson(FLYER_ICONS)};
const STAT_CHOICES = ${scriptJson(STAT_CHOICES)};
${FLYER_JS}`;
    return renderShell({ title: 'Flyer studio · Market Insights', active: 'flyers', member, hubUrl, body, script, css: FLYER_CSS });
}

const FLYER_CSS = `
body { background: var(--mi-bg); }
.fs { display: grid; grid-template-columns: 360px minmax(0, 1fr); min-height: calc(100vh - 65px); }
.fs-panel { background: var(--mi-surface); border-right: 1px solid var(--mi-line); padding: 8px 20px 40px; overflow-y: auto; max-height: calc(100vh - 65px); position: sticky; top: 65px; }
.fs-sec { padding: 18px 0; border-bottom: 1px solid var(--mi-line); display: grid; gap: 12px; }
.fs-sec:last-child { border-bottom: 0; }
.fs-sec h2 { margin: 0; font-size: 13px; font-weight: 700; text-transform: uppercase; letter-spacing: .06em; color: var(--mi-muted); }
.tpl { display: grid; grid-template-columns: repeat(3, 1fr); gap: 8px; }
.tpl button { font: inherit; font-size: 12.5px; font-weight: 600; color: var(--mi-text); background: var(--mi-surface); border: 1px solid var(--mi-line); border-radius: 12px; padding: 8px 6px 9px; cursor: pointer; display: grid; gap: 7px; justify-items: center; }
.tpl button[aria-checked="true"] { border-color: var(--mi-accent); box-shadow: 0 0 0 1px var(--mi-accent) inset; color: var(--mi-accent); }
.tpl-th { width: 100%; aspect-ratio: 3 / 3.6; border-radius: 7px; border: 1px solid var(--mi-line); display: grid; padding: 6px; gap: 4px; align-content: start; background: #fff; }
.tpl-th i { display: block; border-radius: 3px; background: #dbe5f5; height: 8px; }
.th-ed i:nth-child(1) { width: 70%; background: #0f172a; } .th-ed i:nth-child(2) { height: 22px; background: #eaf2ff; } .th-ed i:nth-child(3) { height: 10px; }
.th-bo { background: #0b63e5; border-color: #0b63e5; } .th-bo i { background: rgba(255,255,255,.35); } .th-bo i:nth-child(1) { width: 60%; background: #fff; } .th-bo i:nth-child(2) { height: 18px; }
.th-gr { grid-template-columns: 1fr 1fr; } .th-gr i { height: 16px; background: #eef2f7; } .th-gr i:nth-child(1), .th-gr i:nth-child(2) { background: #0b63e5; height: 8px; }
.sizes { display: grid; gap: 6px; }
.sizes button { font: inherit; text-align: left; background: var(--mi-surface); border: 1px solid var(--mi-line); border-radius: 12px; padding: 9px 12px; cursor: pointer; color: var(--mi-text); display: grid; gap: 1px; }
.sizes button b { font-size: 13.5px; } .sizes button span { font-size: 12px; color: var(--mi-muted); }
.sizes button[aria-checked="true"] { border-color: var(--mi-accent); background: var(--mi-accent-weak); }
.sizes button[aria-checked="true"] b { color: var(--mi-accent); }
.fld { display: grid; gap: 6px; font-size: 13px; font-weight: 600; }
.fld > span { display: flex; justify-content: space-between; align-items: baseline; }
.fld em { font-style: normal; font-weight: 500; color: var(--mi-muted); font-size: 12px; }
.fld select, .fld input, .fld textarea { width: 100%; }
.fld textarea { resize: vertical; line-height: 1.45; }
.row2 { display: grid; grid-template-columns: 1fr 1fr; gap: 10px; }
.chips { display: flex; flex-wrap: wrap; gap: 6px; }
.chips .chip { font-size: 12.5px; padding: 6px 10px; }
.chips .chip:disabled { opacity: .4; cursor: default; }
.link { font: inherit; font-size: 12.5px; font-weight: 600; color: var(--mi-accent); background: none; border: 0; padding: 0; cursor: pointer; }
.clr-pick { display: flex; gap: 14px; align-items: center; flex-wrap: wrap; }
.clr-pick label { display: flex; align-items: center; gap: 8px; font-size: 13px; font-weight: 600; }
.clr-pick input { width: 40px; height: 34px; border: 1px solid var(--mi-line); border-radius: 9px; padding: 2px; background: var(--mi-surface); cursor: pointer; }
.hint { font-size: 12.5px; color: var(--mi-muted); margin: 0; line-height: 1.45; }
.fs-stage { display: flex; flex-direction: column; min-width: 0; }
.fs-bar { display: flex; justify-content: space-between; align-items: center; gap: 12px; flex-wrap: wrap; padding: 16px 24px; border-bottom: 1px solid var(--mi-line); background: var(--mi-surface); }
.fs-bar-t { display: grid; } .fs-bar-t b { font-size: 16px; } .fs-bar-t span { font-size: 12.5px; color: var(--mi-muted); }
.fs-bar-a { display: flex; gap: 8px; flex-wrap: wrap; }
.fs-canvas { flex: 1; display: grid; place-items: center; padding: 32px; background-color: var(--mi-surface-2); background-image: radial-gradient(var(--mi-line) 1px, transparent 1px); background-size: 18px 18px; min-height: 500px; }
.fs-paper { box-shadow: 0 18px 50px rgba(15, 23, 42, .18), 0 2px 6px rgba(15, 23, 42, .08); background: #fff; border-radius: 4px; overflow: hidden; line-height: 0; }
.fs-paper svg { display: block; width: 100%; height: 100%; }
.fs-load { line-height: 1.4; padding: 40px; color: #64748b; font-size: 14px; }
#print-area { display: none; }
@media (max-width: 980px) { .fs { grid-template-columns: 1fr; } .fs-panel { position: static; max-height: none; border-right: 0; border-bottom: 1px solid var(--mi-line); } }
@media print {
  @page { size: letter; margin: 0; }
  body > *:not(#print-area) { display: none !important; }
  #print-area { display: block !important; }
  #print-area svg { width: 8.5in; height: 11in; display: block; }
  html, body { background: #fff !important; margin: 0; }
}
`;

const FLYER_JS = String.raw`
const $ = id => document.getElementById(id);
const qs = new URLSearchParams(location.search);
const SIZES = {
  letter: { w: 850, h: 1100, scale: 3, name: 'Letter · 8.5 × 11 in', file: 'letter' },
  square: { w: 1080, h: 1080, scale: 1, name: 'Instagram post · 1080 × 1080', file: 'square' },
  story: { w: 1080, h: 1920, scale: 1, name: 'Story · 1080 × 1920', file: 'story' },
  landscape: { w: 1200, h: 628, scale: 1, name: 'Social post · 1200 × 628', file: 'social' },
};
const TEMPLATE_NAMES = { editorial: 'Editorial', bold: 'Bold', grid: 'Snapshot grid' };
const MAX_STATS = { editorial: 4, bold: 3, grid: 5 };
const FONT = "Inter, 'Helvetica Neue', Helvetica, Arial, sans-serif";
const brandP = ME.brand.primary_color || '#0b63e5', brandA = ME.brand.accent_color || '#f08a24';

const st = {
  template: ['editorial', 'bold', 'grid'].includes(qs.get('template')) ? qs.get('template') : ME.export.template,
  size: SIZES[qs.get('size')] ? qs.get('size') : ME.export.size,
  area: qs.get('area') || 'all', type: qs.get('type') || 'all', band: qs.get('band') || 'all', period: qs.get('period') || '',
  metric: qs.get('metric') || 'median_sold_price',
  stats: ['units_sold', 'median_days_to_contract', 'active_inventory', 'months_supply', 'avg_sale_to_list'],
  title: '', msg: '', msgAuto: true, p: brandP, a: brandA,
};
let OPT = null, SUM = null, SER = null, IMG = { photo: null, logo: null }, renderTimer = 0;

/* ---------- small helpers ---------- */
const xml = v => String(v == null ? '' : v).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' })[c]);
const seg = () => st.area + '|' + st.type + '|' + st.band;
const areaName = a => { const x = OPT.areas.find(z => z.key === a); return x ? x.label : a; };
const filterText = () => [st.type !== 'all' ? OPT.types[st.type] : null, st.band !== 'all' ? OPT.bands[st.band] : null].filter(Boolean).join(' · ');
const monthLong = p => { const [y, m] = p.split('-'); return ['January','February','March','April','May','June','July','August','September','October','November','December'][+m - 1] + ' ' + y; };
const monthOnly = p => monthLong(p).split(' ')[0];
const measureCtx = document.createElement('canvas').getContext('2d');
function measure(text, size, weight) { measureCtx.font = (weight || 400) + ' ' + size + 'px ' + FONT; return measureCtx.measureText(String(text)).width; }
function fitSize(text, size, weight, maxW, minSize) { let s = size; while (s > (minSize || 6) && measure(text, s, weight) > maxW) s -= 0.5; return s; }
function wrap(text, size, weight, maxW, maxLines) {
  const words = String(text || '').split(/\s+/).filter(Boolean), lines = [];
  let cur = '';
  for (let i = 0; i < words.length; i++) {
    const tryLine = cur ? cur + ' ' + words[i] : words[i];
    if (measure(tryLine, size, weight) <= maxW || !cur) { cur = tryLine; continue; }
    lines.push(cur); cur = words[i];
    if (lines.length === maxLines) { cur = ''; break; }
  }
  if (cur && lines.length < maxLines) lines.push(cur);
  const used = lines.join(' ').split(/\s+/).filter(Boolean).length;
  if (used < words.length && lines.length) {
    let last = lines[lines.length - 1];
    while (last && measure(last + '…', size, weight) > maxW) last = last.replace(/\s*\S+$/, '');
    lines[lines.length - 1] = (last || lines[lines.length - 1]) + '…';
  }
  return lines;
}
function hex(c) { const n = parseInt(c.slice(1), 16); return [n >> 16 & 255, n >> 8 & 255, n & 255]; }
function mix(c1, c2, t) { const a = hex(c1), b = hex(c2); return '#' + a.map((v, i) => Math.round(v + (b[i] - v) * t).toString(16).padStart(2, '0')).join(''); }
function lum(c) { const [r, g, b] = hex(c).map(v => { v /= 255; return v <= 0.03928 ? v / 12.92 : Math.pow((v + 0.055) / 1.055, 2.4); }); return 0.2126 * r + 0.7152 * g + 0.0722 * b; }
const onColor = c => lum(c) > 0.45 ? '#0f172a' : '#ffffff';
/** A version of c dark enough to read on white. */
const readable = c => { let x = c, i = 0; while (lum(x) > 0.3 && i++ < 10) x = mix(x, '#000000', 0.12); return x; };
let UID = 0;

/* ---------- SVG building blocks ---------- */
function T(x, top, text, size, weight, fill, o) {
  o = o || {};
  const ls = o.ls ? ' letter-spacing="' + (o.ls * size).toFixed(2) + '"' : '';
  return '<text x="' + x.toFixed(1) + '" y="' + (top + size * 0.8).toFixed(1) + '" font-size="' + size.toFixed(1) + '" font-weight="' + (weight || 400) + '" fill="' + fill + '"' + (o.anchor ? ' text-anchor="' + o.anchor + '"' : '') + ls + (o.opacity ? ' fill-opacity="' + o.opacity + '"' : '') + '>' + xml(text) + '</text>';
}
function lines(x, top, arr, size, weight, fill, lh, o) { return arr.map((l, i) => T(x, top + i * size * lh, l, size, weight, fill, o)).join(''); }
function rect(x, y, w, h, r, fill, o) { o = o || {}; return '<rect x="' + x.toFixed(1) + '" y="' + y.toFixed(1) + '" width="' + Math.max(0, w).toFixed(1) + '" height="' + Math.max(0, h).toFixed(1) + '" rx="' + r + '" fill="' + fill + '"' + (o.stroke ? ' stroke="' + o.stroke + '" stroke-width="' + (o.sw || 1) + '"' : '') + (o.opacity != null ? ' fill-opacity="' + o.opacity + '"' : '') + '/>'; }
function ico(name, x, y, size, color, sw) { const k = size / 24; return '<g transform="translate(' + x.toFixed(1) + ' ' + y.toFixed(1) + ') scale(' + k.toFixed(4) + ')" fill="none" stroke="' + color + '" stroke-width="' + (sw || 1.9) + '" stroke-linecap="round" stroke-linejoin="round">' + (ICON_PATHS[name] || '') + '</g>'; }
function pill(x, top, text, size, bg, fg, o) {
  const w = measure(text, size, 700) + size * 1.5, h = size * 2;
  const x0 = o && o.anchor === 'end' ? x - w : x;
  return { w, h, svg: rect(x0, top, w, h, h / 2, bg) + T(x0 + size * 0.75, top + size * 0.5, text, size, 700, fg) };
}
function deltaInfo(key, value, ref) {
  const m = OPT.metrics[key]; const d = MI.delta(value, ref, m.format, m.good);
  if (!d) return null;
  return { text: (d.dir === 'up' ? '▲ ' : d.dir === 'down' ? '▼ ' : '') + d.text, tone: d.tone };
}
const TONES = { good: ['#e3f5ea', '#157a45'], bad: ['#fdeaea', '#b42318'], neutral: ['#eef1f5', '#475569'] };
function shortFmt(v, f) {
  if (v == null) return '';
  if (f === 'usd' || f === 'usd2') return v >= 1e6 ? '$' + (v / 1e6).toFixed(v >= 1e7 ? 0 : 1) + 'M' : v >= 1e3 ? '$' + Math.round(v / 1e3) + 'K' : '$' + Math.round(v);
  if (f === 'pct1') return (v * 100).toFixed(v < 0.1 ? 1 : 0) + '%';
  if (f === 'dec1') return v.toFixed(1);
  return v >= 1e4 ? Math.round(v / 1e3) + 'K' : v >= 1e3 ? (v / 1e3).toFixed(1) + 'K' : String(Math.round(v));
}
function niceTicks(lo, hi, n) {
  if (lo === hi) { hi = lo + 1; lo = lo - 1; }
  const step0 = (hi - lo) / n, mag = Math.pow(10, Math.floor(Math.log10(step0)));
  const step = [1, 2, 2.5, 5, 10].map(x => x * mag).find(x => x >= step0);
  const out = []; for (let v = Math.floor(lo / step) * step; v <= Math.ceil(hi / step) * step + step * 1e-6; v += step) out.push(+v.toFixed(10));
  return out;
}
/** Area chart with three gridlines, month labels and a marked last point. c = { line, fill, grid, text, size } */
function chart(x, y, w, h, periods, values, fmt, c) {
  const pts = values.map((v, i) => [i, v]).filter(p => p[1] != null);
  if (pts.length < 2) return T(x + w / 2, y + h / 2 - c.size, 'Not enough history for this selection', c.size, 500, c.text, { anchor: 'middle' });
  const vs = pts.map(p => p[1]);
  const ticks = niceTicks(Math.min(...vs), Math.max(...vs), 3);
  const lo = ticks[0], hi = ticks[ticks.length - 1];
  const labW = Math.max(...ticks.map(t => measure(shortFmt(t, fmt), c.size, 500))) + c.size * 0.8;
  const x0 = x + labW, x1 = x + w - c.size * 0.6, y0 = y + c.size * 0.4, y1 = y + h - c.size * 1.9;
  const n = values.length;
  const X = i => x0 + (n <= 1 ? 0 : i * (x1 - x0) / (n - 1)), Y = v => y1 - (v - lo) / (hi - lo || 1) * (y1 - y0);
  let out = '';
  ticks.forEach(t => {
    out += '<line x1="' + x0.toFixed(1) + '" x2="' + x1.toFixed(1) + '" y1="' + Y(t).toFixed(1) + '" y2="' + Y(t).toFixed(1) + '" stroke="' + c.grid + '" stroke-width="' + Math.max(1, c.size * 0.08).toFixed(2) + '"/>';
    out += T(x0 - c.size * 0.6, Y(t) - c.size * 0.55, shortFmt(t, fmt), c.size, 500, c.text, { anchor: 'end' });
  });
  const lab = [0, Math.round((n - 1) / 2), n - 1];
  lab.forEach((i, k) => out += T(X(i), y1 + c.size * 0.55, MI.monthLabel(periods[i], true), c.size, 500, c.text, { anchor: k === 0 ? 'start' : k === 2 ? 'end' : 'middle' }));
  let d = '', pen = false;
  values.forEach((v, i) => { if (v == null) { pen = false; return; } d += (pen ? 'L' : 'M') + X(i).toFixed(1) + ' ' + Y(v).toFixed(1); pen = true; });
  const first = pts[0][0], last = pts[pts.length - 1][0], gid = 'g' + (++UID);
  out += '<defs><linearGradient id="' + gid + '" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stop-color="' + c.fill + '" stop-opacity="' + (c.fillOpacity || 0.28) + '"/><stop offset="1" stop-color="' + c.fill + '" stop-opacity="0"/></linearGradient></defs>';
  out += '<path d="' + d + 'L' + X(last).toFixed(1) + ' ' + y1.toFixed(1) + 'L' + X(first).toFixed(1) + ' ' + y1.toFixed(1) + 'Z" fill="url(#' + gid + ')"/>';
  out += '<path d="' + d + '" fill="none" stroke="' + c.line + '" stroke-width="' + (c.size * 0.28).toFixed(2) + '" stroke-linejoin="round" stroke-linecap="round"/>';
  const lv = values[last];
  out += '<circle cx="' + X(last).toFixed(1) + '" cy="' + Y(lv).toFixed(1) + '" r="' + (c.size * 0.55).toFixed(1) + '" fill="' + c.line + '" stroke="' + (c.dotRing || '#fff') + '" stroke-width="' + (c.size * 0.25).toFixed(1) + '"/>';
  return out;
}
function sparkline(x, y, w, h, values, color, sw) {
  const v = values.filter(z => z != null); if (v.length < 2) return '';
  const lo = Math.min(...v), hi = Math.max(...v); let d = '', pen = false;
  values.forEach((z, i) => { if (z == null) { pen = false; return; } d += (pen ? 'L' : 'M') + (x + i * w / (values.length - 1)).toFixed(1) + ' ' + (y + h - (z - lo) / (hi - lo || 1) * h).toFixed(1); pen = true; });
  return '<path d="' + d + '" fill="none" stroke="' + color + '" stroke-width="' + sw + '" stroke-linecap="round" stroke-linejoin="round"/>';
}
function imageBox(href, x, y, w, h, align) { return href ? '<image href="' + href + '" x="' + x.toFixed(1) + '" y="' + y.toFixed(1) + '" width="' + w.toFixed(1) + '" height="' + h.toFixed(1) + '" preserveAspectRatio="' + (align || 'xMidYMid') + ' meet"/>' : ''; }
function photoCircle(href, cx, cy, r, ring) {
  if (!href) return '';
  const id = 'ph' + (++UID);
  return '<defs><clipPath id="' + id + '"><circle cx="' + cx + '" cy="' + cy + '" r="' + r + '"/></clipPath></defs>' +
    (ring ? '<circle cx="' + cx + '" cy="' + cy + '" r="' + (r + ring.w) + '" fill="' + ring.c + '"/>' : '') +
    '<image href="' + href + '" x="' + (cx - r) + '" y="' + (cy - r) + '" width="' + 2 * r + '" height="' + 2 * r + '" preserveAspectRatio="xMidYMid slice" clip-path="url(#' + id + ')"/>';
}

/* ---------- content model ---------- */
function brand() {
  const b = ME.brand, x = ME.export;
  const site = b.website ? b.website.replace(/^https?:\/\//, '').replace(/\/$/, '') : '';
  return {
    name: b.display_name || ME.member.name || 'Your name',
    sub: [b.title, b.brokerage].filter(Boolean).join(' · '),
    contact: [x.showPhone && b.phone, x.showEmail && b.email, x.showWebsite && site].filter(Boolean),
    license: x.showLicense && b.license ? 'Lic. ' + b.license : '',
    tagline: b.tagline || '',
    photo: x.showPhoto ? IMG.photo : null, logo: x.showLogo ? IMG.logo : null,
    foot: [(x.cobrand ? 'Data: Southwest Florida MLS via Coconut Coast REALTORS®.' : 'Data: Southwest Florida MLS.') + ' ' + monthLong(st.period) + ' residential sales; deemed reliable but not guaranteed.', x.disclaimer].filter(Boolean).join(' '),
  };
}
function stat(key) {
  const m = OPT.metrics[key], v = SUM.metrics[key];
  return { key, label: m.label, value: MI.fmt(v.value, m.format), raw: v.value, delta: deltaInfo(key, v.value, v.yoy), icon: METRIC_ICON[key] || 'chart', series: SER && SER.series[key] ? SER.series[key].slice(-12) : [] };
}
function autoTitle() { return (st.area === 'all' ? 'Southwest Florida' : areaName(st.area)) + ' Market Update'; }
function autoMessage() {
  const m = SUM.metrics, out = [];
  const place = st.area === 'all' ? 'Lee, Collier and Hendry counties' : areaName(st.area);
  const what = filterText() ? filterText().toLowerCase() + ' homes' : 'homes';
  if (m.median_sold_price.value != null) {
    const d = MI.delta(m.median_sold_price.value, m.median_sold_price.yoy, 'usd', 'up');
    out.push('The median price for ' + what + ' sold in ' + place + ' was ' + MI.fmt(m.median_sold_price.value, 'usd') + ' in ' + monthOnly(st.period) + (d && d.dir !== 'flat' ? ', ' + (d.dir === 'up' ? 'up ' : 'down ') + d.text.replace(/^[+−]/, '') + ' from a year ago.' : '.'));
  }
  if (m.median_days_to_contract.value != null) out.push('Homes went under contract in a median of ' + MI.fmt(m.median_days_to_contract.value, 'days') + '.');
  if (m.months_supply.value != null) { const s = m.months_supply.value; out.push(MI.fmt(s, 'dec1') + ' months of supply points to ' + (s < 4 ? "a seller's market." : s <= 6 ? 'a balanced market.' : "a buyer's market.")); }
  return out.join(' ');
}
function model() {
  return {
    eyebrow: 'MARKET REPORT  ·  ' + monthLong(st.period).toUpperCase(),
    title: st.title || autoTitle(),
    sub: [st.area === 'all' ? 'Lee, Collier & Hendry counties' : areaName(st.area), filterText()].filter(Boolean).join('  ·  '),
    hero: stat(st.metric),
    stats: st.stats.filter(k => k !== st.metric).slice(0, MAX_STATS[st.template]).map(stat),
    msg: st.msg,
    periods: SER ? SER.periods : [], values: SER ? SER.series[st.metric] : [],
    brand: brand(),
  };
}

/* ---------- shared pieces ---------- */
/** Agent contact block. dark = on a dark background. Returns svg. */
function agentBlock(x, y, w, h, M, s, colors) {
  const B = M.brand; let out = '';
  const r = h * 0.42, hasPhoto = Boolean(B.photo);
  const logoW = B.logo ? Math.min(w * 0.24, h * 2.6) : 0;
  if (hasPhoto) out += photoCircle(B.photo, x + r, y + h / 2, r, { w: s * 0.35, c: colors.ring });
  const tx = x + (hasPhoto ? 2 * r + s * 2.2 : 0), tw = w - (tx - x) - (logoW ? logoW + s * 2 : 0);
  const nameSize = fitSize(B.name, s * 3.1, 800, tw, s * 2);
  const rows = [];
  rows.push([B.name, nameSize, 800, colors.name]);
  if (B.sub) rows.push([B.sub, fitSize(B.sub, s * 1.75, 500, tw, s * 1.2), 500, colors.sub]);
  const contact = B.contact.join('   ·   ');
  if (contact) rows.push([contact, fitSize(contact, s * 1.75, 600, tw, s * 1.15), 600, colors.contact]);
  if (B.license) rows.push([B.license, s * 1.35, 500, colors.sub]);
  const total = rows.reduce((a, r0, i) => a + r0[1] * (i ? 1.45 : 1.25), 0);
  let ty = y + (h - total) / 2;
  rows.forEach((r0, i) => { out += T(tx, ty, r0[0], r0[1], r0[2], r0[3]); ty += r0[1] * (i ? 1.45 : 1.3); });
  if (B.logo) out += imageBox(B.logo, x + w - logoW, y + h * 0.15, logoW, h * 0.7, 'xMaxYMid');
  return out;
}
function footer(x, top, w, M, s, color, maxLines) {
  const size = s * 1.2;
  return lines(x, top, wrap(M.brand.foot, size, 400, w, maxLines || 3), size, 400, color, 1.4);
}
function statTile(x, y, w, h, S, s, c, opts) {
  opts = opts || {};
  let out = rect(x, y, w, h, s * 1.6, c.bg, { stroke: c.border, sw: Math.max(1, s * 0.12) });
  const pad = s * 2, isz = s * 4.2;
  out += rect(x + pad, y + pad, isz, isz, s * 1.1, c.icoBg) + ico(S.icon, x + pad + isz * 0.22, y + pad + isz * 0.22, isz * 0.56, c.icoFg, 2);
  const lw = w - pad * 2 - isz - s * 1.2;
  const lab = wrap(S.label, s * 1.6, 600, lw, 2);
  out += lines(x + pad + isz + s * 1.2, y + pad + isz / 2 - lab.length * s * 1.6 * 1.25 / 2 + s * 0.1, lab, s * 1.6, 600, c.label, 1.25);
  const vTop = y + pad + isz + s * 1.6;
  const vSize = fitSize(S.value, Math.min(opts.valueSize || s * 3.6, (h - pad * 2 - isz - s * 1.6) * 0.62), 800, w - pad * 2, s * 2);
  out += T(x + pad, vTop, S.value, vSize, 800, c.value, { ls: -0.02 });
  if (S.delta) {
    const tone = TONES[S.delta.tone], pt = S.delta.text + ' YoY', ps = s * 1.3;
    const below = vTop + vSize * 1.25 + ps * 2 <= y + h - s * 1.2;
    const besideX = x + pad + measure(S.value, vSize, 800) + s * 1.4;
    if (below) out += pill(x + pad, vTop + vSize * 1.25, pt, ps, c.pillBg ? c.pillBg : tone[0], c.pillFg ? c.pillFg : tone[1]).svg;
    else if (besideX + measure(pt, ps, 700) + ps * 1.5 <= x + w - pad) out += pill(besideX, vTop + vSize * 0.5 - ps, pt, ps, c.pillBg ? c.pillBg : tone[0], c.pillFg ? c.pillFg : tone[1]).svg;
  }
  if (opts.spark && S.series.length > 2) {
    const sh = Math.min(h - (vTop - y) - vSize * 1.25 - s * 2.6 - pad - s, w * 0.26);
    if (sh > s * 2.5) out += sparkline(x + pad, y + h - pad - sh, w - pad * 2, sh, S.series, c.spark, s * 0.32);
  }
  return out;
}

/* ---------- templates ---------- */
function orient(W, H) { return W / H > 1.4 ? 'landscape' : H / W > 1.5 ? 'story' : H / W > 1.15 ? 'letter' : 'square'; }

function editorial(W, H, M) {
  const o = orient(W, H), P = st.p, Pr = readable(P), A = st.a, s = (o === 'landscape' ? H : W) / 100;
  const ink = '#0f172a', muted = '#64748b', line = '#e5e7eb';
  const m = o === 'landscape' ? s * 6.5 : s * 7;
  let out = rect(0, 0, W, H, 0, '#ffffff') + rect(0, 0, W, s * 1.1, 0, P);
  const tile = { bg: '#ffffff', border: line, icoBg: mix(P, '#ffffff', 0.88), icoFg: Pr, label: muted, value: ink };
  const agentColors = { name: Pr, sub: muted, contact: ink, ring: mix(P, '#ffffff', 0.75) };
  // header: eyebrow + logo
  const eyeSize = s * 1.55;
  out += T(m, m, M.eyebrow, eyeSize, 700, readable(A), { ls: 0.12 });
  if (o === 'landscape') {
    const lw = W * 0.42, rx = m + lw + s * 5, rw = W - rx - m;
    let y = m + eyeSize * 2.4;
    const tSize = s * 6.2, tl = wrap(M.title, tSize, 800, lw, 2);
    out += lines(m, y, tl, tSize, 800, ink, 1.08, { ls: -0.02 }); y += tl.length * tSize * 1.08 + s * 1.2;
    out += T(m, y, M.sub, s * 2.1, 500, muted); y += s * 5;
    out += T(m, y, M.hero.label, s * 2.1, 700, Pr); y += s * 3;
    const vS = fitSize(M.hero.value, s * 9.5, 800, lw, s * 5); out += T(m, y, M.hero.value, vS, 800, ink, { ls: -0.03 }); y += vS * 1.12;
    if (M.hero.delta) { const t = TONES[M.hero.delta.tone]; out += pill(m, y, M.hero.delta.text + ' vs last year', s * 1.6, t[0], t[1]).svg; y += s * 5.5; }
    const ml = wrap(M.msg, s * 1.95, 400, lw, 3); out += lines(m, y, ml, s * 1.95, 400, '#334155', 1.45);
    // right: chart card + stats
    const agentH = s * 15, bottom = H - m * 0.7 - agentH;
    const statsH = s * 21, cardY = m * 0.4 + s * 3, cardH = bottom - statsH - s * 3 - cardY;
    out += rect(rx, cardY, rw, cardH, s * 2, mix(P, '#ffffff', 0.94));
    out += chart(rx + s * 2.5, cardY + s * 2.5, rw - s * 5, cardH - s * 4, M.periods, M.values, OPT.metrics[M.hero.key].format, { line: P, fill: P, grid: mix(P, '#ffffff', 0.8), text: muted, size: s * 1.4 });
    const n = Math.min(3, M.stats.length), gap = s * 1.8, tw = (rw - gap * (n - 1)) / n;
    M.stats.slice(0, n).forEach((S, i) => out += statTile(rx + i * (tw + gap), bottom - statsH - s * 1.5, tw, statsH, S, s * 0.9, tile));
    out += '<line x1="' + m + '" x2="' + (W - m) + '" y1="' + (bottom + s * 0.5) + '" y2="' + (bottom + s * 0.5) + '" stroke="' + line + '"/>';
    out += agentBlock(m, bottom + s * 2, W * 0.62, agentH - s * 3, M, s * 0.95, agentColors);
    out += footer(m + W * 0.62 + s * 4, bottom + s * 3.5, W - m * 2 - W * 0.62 - s * 4, M, s * 0.85, muted, 5);
    return out;
  }
  if (M.brand.logo) out += imageBox(M.brand.logo, W - m - s * 20, m - s * 1.6, s * 20, s * 5.2, 'xMaxYMid');
  let y = m + (M.brand.logo ? s * 6.2 : eyeSize * 2.6);
  const tSize = o === 'square' ? s * 5.6 : s * 6.4;
  const oneLine = o === 'square' && fitSize(M.title, tSize, 800, W - m * 2, s * 3) >= tSize * 0.82;
  const tSize2 = oneLine ? fitSize(M.title, tSize, 800, W - m * 2, s * 3) : o === 'square' ? tSize * 0.86 : tSize;
  const tl = oneLine ? [M.title] : wrap(M.title, tSize2, 800, W - m * 2, 2);
  out += lines(m, y, tl, tSize2, 800, ink, 1.08, { ls: -0.02 }); y += tl.length * tSize2 * 1.08 + s * 1.2;
  out += T(m, y, M.sub, s * 2.1, 500, muted); y += s * 2.1 + s * 3.2;
  // bottom-up: footer, agent
  const footLines = wrap(M.brand.foot, s * 1.2, 400, W - m * 2, 3).length;
  const footTop = H - m * 0.8 - footLines * s * 1.2 * 1.4;
  const agentH = o === 'square' ? s * 11 : s * 13;
  const agentTop = footTop - s * 2.2 - agentH;
  out += footer(m, footTop, W - m * 2, M, s, muted);
  out += '<line x1="' + m + '" x2="' + (W - m) + '" y1="' + (agentTop - s * 1.6) + '" y2="' + (agentTop - s * 1.6) + '" stroke="' + line + '" stroke-width="' + s * 0.12 + '"/>';
  out += agentBlock(m, agentTop, W - m * 2, agentH, M, s, agentColors);
  // middle: hero card, stats, message
  const space = agentTop - s * 4 - y;
  const statsN = o === 'story' ? Math.min(4, M.stats.length) : Math.min(3, M.stats.length);
  const statRows = o === 'story' && statsN > 2 ? 2 : 1, statsCols = o === 'story' && statsN > 2 ? 2 : statsN;
  const statH = o === 'square' ? s * 17 : s * 18.5;
  const msgL = o === 'square' ? [] : wrap(M.msg, s * 2.15, 400, W - m * 2 - s * 3, o === 'story' ? 5 : 4);
  const msgH = msgL.length ? msgL.length * s * 2.15 * 1.5 + s * 3 : 0;
  const statsBlock = statsN ? statRows * statH + (statRows - 1) * s * 2 + s * 2.6 : 0;
  const cardH = Math.max(s * 26, space - statsBlock - msgH);
  out += rect(m, y, W - m * 2, cardH, s * 2.2, mix(P, '#ffffff', 0.93));
  const pad = s * 3.2;
  out += T(m + pad, y + pad, M.hero.label, s * 2.1, 700, Pr);
  const vS = fitSize(M.hero.value, s * (o === 'square' ? 8.4 : 9.4), 800, (W - m * 2 - pad * 2) * 0.62, s * 5);
  out += T(m + pad, y + pad + s * 3.1, M.hero.value, vS, 800, ink, { ls: -0.03 });
  if (M.hero.delta) { const t = TONES[M.hero.delta.tone]; out += pill(W - m - pad, y + pad + s * 3.1 + vS * 0.5 - s * 1.7, M.hero.delta.text + ' vs last year', s * 1.7, '#ffffff', t[1], { anchor: 'end' }).svg; }
  const chTop = y + pad + s * 3.1 + vS * 1.15 + s * 1.2;
  out += chart(m + pad * 0.7, chTop, W - m * 2 - pad * 1.4, y + cardH - pad * 0.6 - chTop, M.periods, M.values, OPT.metrics[M.hero.key].format, { line: P, fill: P, grid: mix(P, '#ffffff', 0.78), text: muted, size: s * 1.45 });
  y += cardH + s * 2.6;
  if (statsN) {
    const gap = s * 2, tw = (W - m * 2 - gap * (statsCols - 1)) / statsCols;
    M.stats.slice(0, statsN).forEach((S, i) => out += statTile(m + (i % statsCols) * (tw + gap), y + Math.floor(i / statsCols) * (statH + gap), tw, statH, S, s, tile));
    y += statRows * statH + (statRows - 1) * gap + s * 3;
  }
  if (msgL.length) {
    out += rect(m, y, s * 0.6, msgL.length * s * 2.15 * 1.5 - s * 0.5, s * 0.3, A);
    out += lines(m + s * 3, y, msgL, s * 2.15, 400, '#334155', 1.5);
  }
  return out;
}

function bold(W, H, M) {
  const o = orient(W, H), P = st.p, A = st.a, s = (o === 'landscape' ? H : W) / 100;
  const ink = onColor(P), dim = ink === '#ffffff' ? 'rgba(255,255,255,0.78)' : 'rgba(15,23,42,0.7)';
  const faint = ink === '#ffffff' ? 'rgba(255,255,255,0.16)' : 'rgba(15,23,42,0.1)';
  const m = s * 7;
  let out = rect(0, 0, W, H, 0, P);
  // decoration: two soft circles in the accent color
  const shade = ink === '#ffffff' ? mix(P, '#ffffff', 0.08) : mix(P, '#000000', 0.06);
  out += '<circle cx="' + (W * 0.96) + '" cy="' + (H * 0.04) + '" r="' + (Math.max(W, H) * 0.36) + '" fill="' + shade + '"/>';
  out += '<circle cx="' + (W * 0.96) + '" cy="' + (H * 0.04) + '" r="' + (Math.max(W, H) * 0.24) + '" fill="' + mix(shade, ink === '#ffffff' ? '#ffffff' : '#000000', 0.06) + '"/>';
  const chipText = monthLong(st.period).toUpperCase();
  const card = { name: '#0f172a', sub: '#64748b', contact: readable(P), ring: mix(P, '#ffffff', 0.7) };
  const agentCard = (x, y, w, h, ss) => rect(x, y, w, h, ss * 2.2, '#ffffff') + agentBlock(x + ss * 3, y + ss * 2, w - ss * 6, h - ss * 4, M, ss, card);
  const statRow = (x, y, w, n, ss) => {
    let r = ''; const cw = w / n;
    M.stats.slice(0, n).forEach((S, i) => {
      const cx = x + i * cw + (i ? ss * 2.5 : 0), cwid = cw - (i ? ss * 2.5 : 0) - ss;
      if (i) r += '<line x1="' + (x + i * cw) + '" x2="' + (x + i * cw) + '" y1="' + y + '" y2="' + (y + ss * 10.5) + '" stroke="' + faint + '" stroke-width="' + ss * 0.15 + '"/>';
      const vs = fitSize(S.value, ss * 4.4, 800, cwid, ss * 2.4);
      r += T(cx, y, S.value, vs, 800, ink, { ls: -0.02 });
      r += lines(cx, y + vs * 1.3, wrap(S.label, ss * 1.6, 500, cwid, 2), ss * 1.6, 500, dim, 1.3);
      if (S.delta) r += T(cx, y + vs * 1.3 + ss * 4.6, S.delta.text + ' YoY', ss * 1.45, 700, ink === '#ffffff' ? '#ffffff' : TONES[S.delta.tone][1], { opacity: 0.92 });
    });
    return r;
  };
  if (o === 'landscape') {
    const lw = W * 0.48;
    let y = m * 0.8;
    out += pill(m, y, chipText, s * 1.5, A, onColor(A)).svg; y += s * 5.5;
    const tl = wrap(M.title, s * 5.6, 800, lw, 2); out += lines(m, y, tl, s * 5.6, 800, ink, 1.08, { ls: -0.02 }); y += tl.length * s * 5.6 * 1.08 + s * 1;
    out += T(m, y, M.sub, s * 2, 500, dim); y += s * 5;
    out += T(m, y, M.hero.label.toUpperCase(), s * 1.6, 700, dim, { ls: 0.1 }); y += s * 2.6;
    const vS = fitSize(M.hero.value, s * 13, 800, lw, s * 6); out += T(m, y, M.hero.value, vS, 800, ink, { ls: -0.035 }); y += vS * 1.08;
    if (M.hero.delta) out += pill(m, y, M.hero.delta.text + ' vs last year', s * 1.7, '#ffffff', TONES[M.hero.delta.tone][1]).svg;
    const rx = m + lw + s * 6, rw = W - rx - m;
    out += chart(rx, m * 0.9, rw, H * 0.44, M.periods, M.values, OPT.metrics[M.hero.key].format, { line: ink, fill: ink, fillOpacity: 0.25, grid: faint, text: dim, size: s * 1.4, dotRing: P });
    out += statRow(rx, m * 0.9 + H * 0.44 + s * 4, rw, Math.min(3, M.stats.length), s * 0.95);
    const cw = (W - m * 2) * 0.64;
    out += agentCard(m, H - m * 0.7 - s * 15, cw, s * 15, s * 0.95);
    const fx = m + cw + s * 4, fl = wrap(M.brand.foot, s * 1.15, 400, W - m - fx, 5);
    out += lines(fx, H - m * 0.7 - s * 7.5 - fl.length * s * 1.15 * 1.4 / 2, fl, s * 1.15, 400, dim, 1.4);
    return out;
  }
  let y = m;
  out += pill(m, y, chipText, s * 1.55, A, onColor(A)).svg;
  if (M.brand.logo) { out += rect(W - m - s * 24, y - s * 1.2, s * 24, s * 7.5, s * 1.4, '#ffffff') + imageBox(M.brand.logo, W - m - s * 22.5, y - s * 0.2, s * 21, s * 5.5); }
  y += s * 7;
  const tSize = o === 'square' ? s * 6 : s * 7, tl = wrap(M.title, tSize, 800, W - m * 2, 2);
  out += lines(m, y, tl, tSize, 800, ink, 1.05, { ls: -0.025 }); y += tl.length * tSize * 1.05 + s * 1.4;
  out += T(m, y, M.sub, s * 2.2, 500, dim); y += s * (o === 'square' ? 5.2 : 7);
  out += T(m, y, M.hero.label.toUpperCase(), s * 1.8, 700, dim, { ls: 0.1 }); y += s * 3;
  const vS = fitSize(M.hero.value, s * (o === 'square' ? 13 : 15.5), 800, W - m * 2, s * 8);
  out += T(m - s * 0.4, y, M.hero.value, vS, 800, ink, { ls: -0.04 }); y += vS * 1.05;
  if (M.hero.delta) { out += pill(m, y, M.hero.delta.text + ' vs last year', s * 1.9, '#ffffff', TONES[M.hero.delta.tone][1]).svg; }
  y += s * 6;
  const agentH = o === 'square' ? s * 15 : s * 17;
  const footLines = wrap(M.brand.foot, s * 1.2, 400, W - m * 2, 2).length;
  const footTop = H - m * 0.7 - footLines * s * 1.2 * 1.4;
  const agentTop = footTop - s * 2.2 - agentH;
  out += lines(m, footTop, wrap(M.brand.foot, s * 1.2, 400, W - m * 2, 2), s * 1.2, 400, dim, 1.4);
  out += agentCard(m, agentTop, W - m * 2, agentH, s);
  const statsH = M.stats.length ? s * 11 : 0;
  const statsTop = agentTop - s * 5 - statsH;
  if (statsH) out += statRow(m, statsTop, W - m * 2, Math.min(3, M.stats.length), s);
  const chH = statsTop - s * 4 - y;
  if (chH > s * 12) out += chart(m, y, W - m * 2, chH, M.periods, M.values, OPT.metrics[M.hero.key].format, { line: ink, fill: ink, fillOpacity: 0.25, grid: faint, text: dim, size: s * 1.5, dotRing: P });
  return out;
}

function grid(W, H, M) {
  const o = orient(W, H), P = st.p, Pr = readable(P), A = st.a, s = (o === 'landscape' ? H : W) / 100;
  const ink = '#0f172a', muted = '#64748b', line = '#e5e7eb', head = onColor(P);
  const m = s * 6.5;
  const tiles = [M.hero, ...M.stats];
  let out = rect(0, 0, W, H, 0, '#f6f8fb');
  // header band (height follows the headline)
  const tw = W - m * 2 - (M.brand.logo ? s * 23 : 0);
  const tSize = o === 'landscape' ? s * 5.6 : s * 6;
  const one = fitSize(M.title, tSize, 800, tw, s * 3.4);
  const tl = one >= tSize * 0.8 || o === 'landscape' ? [M.title] : wrap(M.title, tSize * 0.9, 800, tw, 2);
  const tS = tl.length === 1 ? fitSize(tl[0], tSize, 800, tw, s * 3) : tSize * 0.9;
  const bandH = m * 0.9 + s * 4 + tl.length * tS * 1.08 + s * 1.2 + s * 2 + (o === 'landscape' ? s * 7 : s * 9);
  out += rect(0, 0, W, bandH, 0, P);
  out += '<circle cx="' + (W * 0.97) + '" cy="' + (bandH * 0.05) + '" r="' + (bandH * 0.95) + '" fill="' + (head === '#ffffff' ? mix(P, '#ffffff', 0.08) : mix(P, '#000000', 0.06)) + '"/>';
  out += '<circle cx="' + (W * 0.97 - bandH * 0.95 * 0.72) + '" cy="' + (bandH * 0.05 + bandH * 0.95 * 0.69) + '" r="' + (s * 1.6) + '" fill="' + A + '"/>';
  let y = m * 0.9;
  out += T(m, y, M.eyebrow, s * 1.5, 700, head === '#ffffff' ? 'rgba(255,255,255,0.85)' : 'rgba(15,23,42,0.7)', { ls: 0.12 });
  if (M.brand.logo) out += rect(W - m - s * 21, y - s * 1.3, s * 21, s * 6.4, s * 1.3, '#ffffff') + imageBox(M.brand.logo, W - m - s * 19.8, y - s * 0.5, s * 18.6, s * 4.8);
  y += s * 4;
  out += lines(m, y, tl, tS, 800, head, 1.08, { ls: -0.02 }); y += tl.length * tS * 1.08 + s * 1.2;
  out += T(m, y, M.sub, s * 2, 500, head === '#ffffff' ? 'rgba(255,255,255,0.85)' : 'rgba(15,23,42,0.7)');
  // footer + agent
  const agentH = o === 'landscape' ? s * 14 : o === 'square' ? s * 12 : s * 13;
  const footL = wrap(M.brand.foot, s * 1.15, 400, W - m * 2, 2);
  const footTop = H - m * 0.6 - footL.length * s * 1.15 * 1.4;
  const agentTop = footTop - s * 2 - agentH;
  out += lines(m, footTop, footL, s * 1.15, 400, muted, 1.4);
  out += rect(m, agentTop, W - m * 2, agentH, s * 1.8, '#ffffff', { stroke: line, sw: s * 0.12 });
  out += agentBlock(m + s * 2.5, agentTop + s * 1.5, W - m * 2 - s * 5, agentH - s * 3, M, s * (o === 'landscape' ? 0.85 : 0.92), { name: Pr, sub: muted, contact: ink, ring: mix(P, '#ffffff', 0.75) });
  // tiles grid, overlapping the band slightly
  const cols = o === 'landscape' || o === 'square' ? 3 : 2, rowsN = Math.ceil(tiles.length / cols);
  const top = bandH - (o === 'landscape' ? s * 4 : s * 5), gap = s * 2;
  const msgL = o === 'story' && M.msg ? wrap(M.msg, s * 2.1, 400, W - m * 2 - s * 5, 5) : [];
  const msgH = msgL.length ? msgL.length * s * 2.1 * 1.5 + s * 5 : 0;
  const avail = agentTop - s * 2.4 - top - msgH;
  const th = (avail - gap * (rowsN - 1)) / rowsN, tw2 = (W - m * 2 - gap * (cols - 1)) / cols;
  const tileC = { bg: '#ffffff', border: line, icoBg: mix(P, '#ffffff', 0.88), icoFg: Pr, label: muted, value: ink, spark: P };
  tiles.forEach((S, i) => {
    const tx = m + (i % cols) * (tw2 + gap), ty = top + Math.floor(i / cols) * (th + gap);
    const hero = i === 0;
    out += statTile(tx, ty, tw2, th, S, s * (o === 'landscape' ? 0.82 : 0.95), hero ? { ...tileC, border: P, icoBg: P, icoFg: onColor(P) } : tileC, { spark: true, valueSize: s * (o === 'landscape' ? 3.4 : 4.2) });
    if (hero) out += rect(tx, ty, tw2, th, s * 1.6, 'none', { stroke: P, sw: s * 0.3 });
  });
  if (msgL.length) {
    const my = top + rowsN * th + (rowsN - 1) * gap + s * 2.4;
    out += rect(m, my, W - m * 2, msgH - s * 2.4, s * 1.8, mix(P, '#ffffff', 0.92));
    out += lines(m + s * 2.5, my + s * 1.9, msgL, s * 2.1, 400, '#1e293b', 1.5);
  }
  return out;
}

const TEMPLATES = { editorial, bold, grid };

function buildSvg(fontCss) {
  const z = SIZES[st.size], M = model();
  UID = 0;
  const inner = TEMPLATES[st.template](z.w, z.h, M);
  return '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 ' + z.w + ' ' + z.h + '" width="' + z.w + '" height="' + z.h + '" font-family="' + FONT.replace(/"/g, "'") + '">' +
    (fontCss ? '<style>' + fontCss + '</style>' : '') + inner + '</svg>';
}

/* ---------- preview ---------- */
function fitPaper() {
  const z = SIZES[st.size], host = $('canvas'), paper = $('paper');
  const maxW = host.clientWidth - 64, maxH = Math.max(420, window.innerHeight - 220);
  const k = Math.min(maxW / z.w, maxH / z.h, 1);
  paper.style.width = Math.round(z.w * k) + 'px'; paper.style.height = Math.round(z.h * k) + 'px';
}
function render() {
  if (!SUM) return;
  if (st.msgAuto) { st.msg = autoMessage(); $('f-msg').value = st.msg; }
  $('paper').innerHTML = buildSvg(''); // built from escaped text (xml()) and our own markup
  fitPaper();
  $('stage-title').textContent = TEMPLATE_NAMES[st.template] + ' flyer';
  $('stage-size').textContent = SIZES[st.size].name;
  $('x-pdf').hidden = st.size !== 'letter';
  syncUrl();
}
const later = () => { clearTimeout(renderTimer); renderTimer = setTimeout(render, 60); };
function syncUrl() {
  const p = new URLSearchParams({ template: st.template, size: st.size, metric: st.metric });
  if (st.area !== 'all') p.set('area', st.area); if (st.type !== 'all') p.set('type', st.type); if (st.band !== 'all') p.set('band', st.band);
  if (OPT && st.period !== OPT.latestComplete) p.set('period', st.period);
  history.replaceState(null, '', location.pathname + '?' + p);
}

async function load() {
  $('paper').innerHTML = '<p class="fs-load">Loading market numbers…</p>';
  const metrics = [...new Set([st.metric, ...st.stats])].slice(0, 6);
  [SUM, SER] = await Promise.all([
    MI.api('summary', { seg: seg(), period: st.period }),
    MI.api('series', { seg: seg(), metrics: metrics.join(','), from: MI.shiftMonth(st.period, -23), to: st.period }),
  ]);
  render();
}

/* ---------- controls ---------- */
function radios(host, key, after) {
  host.querySelectorAll('button').forEach(b => {
    b.setAttribute('aria-checked', String(b.dataset.v === st[key]));
    b.onclick = () => { st[key] = b.dataset.v; radios(host, key, after); after(); };
  });
}
function fillSelect(sel, entries, value) { sel.textContent = ''; entries.forEach(([v, l]) => sel.appendChild(MI.el('option', { value: v }, l))); sel.value = value; }
function statChips() {
  const host = $('f-stats'); host.textContent = '';
  const max = MAX_STATS[st.template];
  const chosen = st.stats.filter(k => k !== st.metric);
  STAT_CHOICES.filter(k => k !== st.metric && OPT.metrics[k]).forEach(k => {
    const on = chosen.slice(0, max).includes(k);
    const b = MI.el('button', { class: 'chip', type: 'button', role: 'checkbox', 'aria-checked': String(on) }, OPT.metrics[k].label);
    if (!on && chosen.slice(0, max).length >= max) b.disabled = true;
    b.onclick = () => {
      st.stats = on ? st.stats.filter(z => z !== k) : [...chosen.slice(0, max), k];
      statChips();
      if (SER && !SER.series[k] && !on) load().catch(err => toast(err.message)); else later();
    };
    host.appendChild(b);
  });
  $('stat-n').textContent = Math.min(chosen.length, max) + ' of ' + max;
}

/* ---------- export ---------- */
let FONT_CSS = null;
async function embeddedFonts() {
  if (FONT_CSS !== null) return FONT_CSS;
  try {
    const css = await (await fetch('https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700;800&display=swap')).text();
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
async function toDataUrl(url) {
  if (!url) return null;
  const blob = await (await fetch(url, { credentials: 'same-origin' })).blob();
  return new Promise(r => { const f = new FileReader(); f.onload = () => r(f.result); f.onerror = () => r(null); f.readAsDataURL(blob); });
}
function fileName(ext) {
  const z = SIZES[st.size];
  return ('market-' + (st.area === 'all' ? 'swfl' : st.area.split(':')[1]) + '-' + st.period + '-' + st.template + '-' + z.file).toLowerCase().replace(/[^a-z0-9-]+/g, '-') + '.' + ext;
}
async function downloadPng() {
  const btn = $('x-png'); btn.disabled = true; const label = btn.lastChild.textContent; btn.lastChild.textContent = 'Preparing…';
  try {
    const z = SIZES[st.size];
    const svg = buildSvg(await embeddedFonts());
    const url = URL.createObjectURL(new Blob([svg], { type: 'image/svg+xml' }));
    const img = new Image(); img.decoding = 'sync';
    await new Promise((res, rej) => { img.onload = res; img.onerror = () => rej(new Error('Could not draw the flyer')); img.src = url; });
    const c = document.createElement('canvas'); c.width = z.w * z.scale; c.height = z.h * z.scale;
    const ctx = c.getContext('2d'); ctx.fillStyle = '#fff'; ctx.fillRect(0, 0, c.width, c.height);
    ctx.drawImage(img, 0, 0, c.width, c.height);
    await new Promise(r => setTimeout(r, 60)); ctx.drawImage(img, 0, 0, c.width, c.height); // Safari draws embedded fonts on the second pass
    URL.revokeObjectURL(url);
    const blob = await new Promise(r => c.toBlob(r, 'image/png'));
    const a = MI.el('a', { href: URL.createObjectURL(blob), download: fileName('png') });
    document.body.appendChild(a); a.click(); a.remove();
    toast('Flyer downloaded');
  } catch (e) { toast(e.message || 'Download failed'); }
  finally { btn.disabled = false; btn.lastChild.textContent = label; }
}
async function printPdf() {
  const area = $('print-area');
  area.innerHTML = buildSvg(''); // fonts are already loaded on the page
  const svg = area.querySelector('svg'); svg.setAttribute('width', '8.5in'); svg.setAttribute('height', '11in');
  await document.fonts.ready;
  window.print();
}
function caption() {
  const M = model(), h = M.hero, tags = ['#SWFLRealEstate', '#' + (st.area === 'all' ? 'SouthwestFlorida' : areaName(st.area).replace(/[^A-Za-z0-9]/g, '')) + 'RealEstate', '#MarketUpdate'];
  const lines0 = [M.title + ' (' + monthLong(st.period) + ')', '', h.label + ': ' + h.value + (h.delta ? ' (' + h.delta.text + ' vs last year)' : '')];
  M.stats.forEach(S => lines0.push(S.label + ': ' + S.value));
  lines0.push('', M.msg, '', [M.brand.name, M.brand.contact.join(' · ')].filter(Boolean).join(' · '), '', tags.join(' '));
  return lines0.join('\n');
}

/* ---------- start ---------- */
(async function init() {
  OPT = await MI.api('options');
  if (!st.period || st.period > OPT.latestComplete) st.period = OPT.latestComplete;
  if (!OPT.areas.some(a => a.key === st.area)) st.area = 'all';
  if (!OPT.metrics[st.metric]) st.metric = 'median_sold_price';
  const ag = $('f-area'); ag.textContent = '';
  const groups = { all: 'Region', county: 'Counties', city: 'Cities', zip: 'ZIP codes' };
  for (const kind in groups) { const og = MI.el('optgroup', { label: groups[kind] }); OPT.areas.filter(a => a.kind === kind).forEach(a => og.appendChild(MI.el('option', { value: a.key }, a.label))); if (og.children.length) ag.appendChild(og); }
  ag.value = st.area;
  fillSelect($('f-type'), Object.entries(OPT.types), st.type);
  fillSelect($('f-band'), Object.entries(OPT.bands), st.band);
  const months = []; let p = OPT.latestComplete; for (let i = 0; i < 24 && p >= OPT.months.first; i++, p = MI.shiftMonth(p, -1)) months.push([p, MI.monthLabel(p)]);
  fillSelect($('f-period'), months, st.period);
  fillSelect($('f-metric'), STAT_CHOICES.filter(k => OPT.metrics[k]).map(k => [k, OPT.metrics[k].label]), st.metric);
  ['area', 'type', 'band', 'period'].forEach(k => $('f-' + k).onchange = e => { st[k] = e.target.value; if (k === 'area' && !st.title) $('f-title').placeholder = autoTitle(); load().catch(err => toast(err.message)); });
  $('f-metric').onchange = e => { st.metric = e.target.value; statChips(); load().catch(err => toast(err.message)); };
  $('f-title').placeholder = autoTitle();
  $('f-title').oninput = e => { st.title = e.target.value.trim(); later(); };
  $('f-msg').oninput = e => { st.msg = e.target.value; st.msgAuto = false; later(); };
  $('f-auto').onclick = () => { st.msgAuto = true; render(); };
  $('f-p').value = st.p; $('f-a').value = st.a;
  $('f-p').oninput = e => { st.p = e.target.value; later(); };
  $('f-a').oninput = e => { st.a = e.target.value; later(); };
  $('f-reset').onclick = () => { st.p = brandP; st.a = brandA; $('f-p').value = st.p; $('f-a').value = st.a; render(); };
  radios($('tpl'), 'template', () => { statChips(); render(); });
  radios($('size'), 'size', render);
  statChips();
  $('x-png').onclick = downloadPng;
  $('x-pdf').onclick = printPdf;
  $('x-caption').onclick = async () => { await navigator.clipboard.writeText(caption()); toast('Caption copied'); };
  window.addEventListener('resize', fitPaper);
  [IMG.photo, IMG.logo] = await Promise.all([toDataUrl(ME.brand.photo).catch(() => null), toDataUrl(ME.brand.logo).catch(() => null)]);
  await Promise.all(['400', '500', '600', '700', '800'].map(w => document.fonts.load(w + ' 20px Inter').catch(() => null)));
  await load();
})().catch(e => { $('paper').innerHTML = ''; $('paper').appendChild(MI.el('p', { class: 'fs-load' }, 'Could not load market data: ' + e.message)); });
`;


